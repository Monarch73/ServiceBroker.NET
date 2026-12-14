using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages credit-gated SQL <c>WAITFOR (RECEIVE TOP (@batchSize))</c> loops bound to connected gRPC <c>ConsumeStream</c> sessions,
/// holding each SQL transaction open with per-message savepoints (<c>SAVE TRANSACTION sb_msg_i</c>), Tier 2 <c>DialogTimer</c>
/// delayed redelivery, Tier 3 <c>PoisonMessageGuard</c> + SQL <c>9617</c> disabled-queue detection, and Tier 4 native DLQ routing
/// (<c>ADR-008</c>, <c>ADR-011</c>, <c>FR-020</c>, <c>FR-021</c>, <c>FR-024</c>, <c>FR-037</c>–<c>FR-039</c>, <c>FR-046</c>).
/// </summary>
public sealed partial class EndpointReceiveCoordinator : IReceiveCoordinatorCallbacks, IDisposable
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly SqlServerTransportOptions _options;
    private readonly IHostApplicationLifetime _hostLifetime;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _globalWorkerSlots;
    private readonly MessageSettlementProcessor _settlementProcessor;
    private readonly EndpointReceiveWorker _receiveWorker;
    private readonly ConcurrentDictionary<string, long> _receiveBatchCounts = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, int> _poisonThresholds = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _disabledQueues = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, ConnectedClientStreamDto> _connectedStreams = new(StringComparer.Ordinal);
    private long _leaseExtensionCount;
    private long _leaseExpirationCount;
    private long _quarantinedPoisonCount;
    private long _queueDisabledDetectionCount;
    private long _activeStreamCount;
    private long _activeSqlWorkerCount;
    private long _totalSqlReceiveRoundTrips;

    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointReceiveCoordinator"/> class.
    /// </summary>
    public EndpointReceiveCoordinator(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        IMessageSerializer serializer,
        ServiceBrokerSystemMessageHandler systemHandler,
        DeadLetterRouter deadLetterRouter,
        DelayedRetryScheduler delayedRetryScheduler,
        PoisonMessageGuard poisonGuard,
        IHostApplicationLifetime hostLifetime,
        ILogger<EndpointReceiveCoordinator>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        ArgumentNullException.ThrowIfNull(delayedRetryScheduler);
        ArgumentNullException.ThrowIfNull(poisonGuard);
        ArgumentNullException.ThrowIfNull(hostLifetime);

        _topologyStateProvider = topologyStateProvider;
        _options = options.Value;
        _hostLifetime = hostLifetime;
        _logger = logger ?? (ILogger)NullLogger<EndpointReceiveCoordinator>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _globalWorkerSlots = new SemaphoreSlim(
            Math.Max(1, _options.MaxTotalSqlReceiveWorkers),
            Math.Max(1, _options.MaxTotalSqlReceiveWorkers));

        _settlementProcessor = new MessageSettlementProcessor(
            transport,
            dispatcher,
            _options,
            serializer,
            deadLetterRouter,
            delayedRetryScheduler,
            poisonGuard,
            _timeProvider,
            _logger,
            this);

        _receiveWorker = new EndpointReceiveWorker(
            transactionFactory,
            transport,
            _options,
            serializer,
            systemHandler,
            poisonGuard,
            _settlementProcessor,
            _timeProvider,
            _logger,
            this);
    }

    /// <summary>
    /// Returns the cumulative number of non-empty SQL <c>RECEIVE</c> batches executed for <paramref name="endpointName"/>.
    /// </summary>
    public long GetReceiveBatchCount(string endpointName) =>
        _receiveBatchCounts.TryGetValue(endpointName, out long count) ? count : 0;

    /// <summary>Gets the cumulative count of delivery lease extensions granted in response to client heartbeats (<c>FR-046</c>).</summary>
    public long LeaseExtensionCount => Volatile.Read(ref _leaseExtensionCount);

    /// <summary>Gets the cumulative count of delivery leases that expired without settlement, triggering SQL rollback (<c>FR-046</c>).</summary>
    public long LeaseExpirationCount => Volatile.Read(ref _leaseExpirationCount);

    internal long TotalSqlReceiveRoundTrips => Volatile.Read(ref _totalSqlReceiveRoundTrips);

    /// <summary>Gets the cumulative count of poison messages quarantined directly to native DLQ (<c>FR-039</c>).</summary>
    public long QuarantinedPoisonCount => Volatile.Read(ref _quarantinedPoisonCount);

    /// <summary>Gets the cumulative count of SQL error <c>9617</c> disabled-queue detections (<c>FR-039</c>).</summary>
    public long QueueDisabledDetectionCount => Volatile.Read(ref _queueDisabledDetectionCount);

    /// <summary>Gets the current number of connected bidirectional gRPC <c>ConsumeStream</c> sessions.</summary>
    public long ActiveStreamCount => Volatile.Read(ref _activeStreamCount);

    /// <summary>Gets the current number of active SQL Server <c>WAITFOR (RECEIVE)</c> workers.</summary>
    public long ActiveSqlWorkerCount => Volatile.Read(ref _activeSqlWorkerCount);

    TopologyModel IReceiveCoordinatorCallbacks.CurrentModel => _topologyStateProvider.CurrentModel;

    string IReceiveCoordinatorCallbacks.CurrentSchemaName => _topologyStateProvider.CurrentModel.SchemaName;

    /// <summary>Returns <see langword="true"/> if <paramref name="endpointName"/> is currently flagged as disabled (<c>is_receive_enabled = 0</c>).</summary>
    public bool IsQueueDisabled(string endpointName) => _disabledQueues.ContainsKey(endpointName);

    /// <summary>Returns a snapshot of endpoint names currently flagged as disabled (<c>is_receive_enabled = 0</c>).</summary>
    public IReadOnlyList<string> GetDisabledEndpoints() => [.. _disabledQueues.Keys];

    /// <summary>Returns a live snapshot of all currently connected gRPC <c>ConsumeStream</c> sessions (<c>FR-048</c>, <c>FR-049</c>).</summary>
    public IReadOnlyList<ConnectedClientStreamDto> GetConnectedClients() =>
        _connectedStreams.Values
            .OrderBy(static c => c.EndpointName, StringComparer.OrdinalIgnoreCase)
            .ThenBy(static c => c.ConnectedAtUtc)
            .ToArray();

    /// <summary>Records an endpoint's poison rollback quarantine threshold (<c>1..4</c>, strictly below SQL Server's 5-rollback limit).</summary>
    public void SetPoisonRollbackThreshold(string endpointName, int threshold)
    {
        if (!string.IsNullOrWhiteSpace(endpointName) && threshold > 0)
        {
            _poisonThresholds[endpointName] = Math.Clamp(
                threshold,
                PoisonMessageGuard.MinRollbackThreshold,
                PoisonMessageGuard.MaxRollbackThreshold);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _globalWorkerSlots.Dispose();
    }

    Task IReceiveCoordinatorCallbacks.WaitForGlobalWorkerSlotAsync(CancellationToken cancellationToken) =>
        _globalWorkerSlots.WaitAsync(cancellationToken);

    void IReceiveCoordinatorCallbacks.ReleaseGlobalWorkerSlot() =>
        _globalWorkerSlots.Release();

    void IReceiveCoordinatorCallbacks.IncrementActiveSqlWorker(string endpointName)
    {
        Interlocked.Increment(ref _activeSqlWorkerCount);
        ServiceBrokerMetrics.AdjustActiveSqlWorkers(endpointName, +1);
    }

    void IReceiveCoordinatorCallbacks.DecrementActiveSqlWorker(string endpointName)
    {
        Interlocked.Decrement(ref _activeSqlWorkerCount);
        ServiceBrokerMetrics.AdjustActiveSqlWorkers(endpointName, -1);
    }

    void IReceiveCoordinatorCallbacks.IncrementSqlReceiveRoundTrip() =>
        Interlocked.Increment(ref _totalSqlReceiveRoundTrips);

    void IReceiveCoordinatorCallbacks.IncrementReceiveBatchCount(string endpointName) =>
        _receiveBatchCounts.AddOrUpdate(endpointName, 1, static (_, prev) => prev + 1);

    int IReceiveCoordinatorCallbacks.GetPoisonRollbackThreshold(string endpointName) =>
        _poisonThresholds.TryGetValue(endpointName, out int configuredThreshold)
            ? configuredThreshold
            : _options.DefaultPoisonRollbackThreshold;

    void IReceiveCoordinatorCallbacks.MarkQueueDisabled(string endpointName, DateTimeOffset detectedAtUtc)
    {
        _disabledQueues[endpointName] = detectedAtUtc;
        Interlocked.Increment(ref _queueDisabledDetectionCount);
    }

    void IReceiveCoordinatorCallbacks.ClearQueueDisabledState(string endpointName) =>
        _disabledQueues.TryRemove(endpointName, out _);

    void IReceiveCoordinatorCallbacks.IncrementLeaseExpiration() =>
        Interlocked.Increment(ref _leaseExpirationCount);

    void IReceiveCoordinatorCallbacks.IncrementQuarantinedPoison() =>
        Interlocked.Increment(ref _quarantinedPoisonCount);

    string IReceiveCoordinatorCallbacks.ResolveTargetServiceUri(string endpointName) =>
        _topologyStateProvider.ResolveTargetServiceUri(endpointName);

    /// <summary>
    /// Runs a single bidirectional <c>ConsumeStream</c> session for a connected <c>ServiceBroker.Net.Client</c>.
    /// </summary>
    internal async Task RunStreamSessionAsync(
        IConsumeDeliverySession session,
        CancellationToken callCancellationToken)
    {
        ArgumentNullException.ThrowIfNull(session);

        ConsumeSessionInit init = session.Init;
        EndpointTopologyModel endpoint = await _topologyStateProvider
            .RegisterEndpointAsync(init.EndpointName, cancellationToken: callCancellationToken)
            .ConfigureAwait(false);

        int initialCredits = Math.Clamp(
            init.InitialCredits <= 0 ? 1 : init.InitialCredits,
            1,
            _options.MaxClientCreditsPerStream);
        int batchSize = Math.Clamp(init.ReceiveBatchSize <= 0 ? 1 : init.ReceiveBatchSize, 1, SqlServiceBrokerTransport.MaxReceiveBatchSize);
        int effectiveBatchSize = Math.Min(batchSize, initialCredits);
        int workerCount = Math.Clamp(initialCredits / effectiveBatchSize, 1, Math.Max(1, _options.MaxTotalSqlReceiveWorkers));

        string streamId = Guid.CreateVersion7().ToString("N");
        _connectedStreams[streamId] = new ConnectedClientStreamDto(
            StreamId: streamId,
            ClientInstanceId: init.ClientInstanceId,
            ApplicationName: init.ApplicationName,
            EndpointName: endpoint.EndpointName,
            InitialCredits: initialCredits,
            ReceiveBatchSize: effectiveBatchSize,
            ConnectedAtUtc: _timeProvider.GetUtcNow());

        Interlocked.Increment(ref _activeStreamCount);
        ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.EndpointName, ServiceBrokerDiagnostics.Components.Service, +1);
        LogClientConnected(_logger, init.ClientInstanceId, endpoint.EndpointName, initialCredits);

        using var creditWindow = new CreditWindow(initialCredits);
        using var stopAcceptingCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken, _hostLifetime.ApplicationStopping);
        using var readerCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken);
        using var abortCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken);
        var pending = new ConcurrentDictionary<string, PendingDelivery>(StringComparer.Ordinal);

        // Notify client gracefully if server host begins shutting down
        Task drainingNotifyTask = Task.CompletedTask;
        CancellationTokenRegistration shutdownReg = _hostLifetime.ApplicationStopping.Register(() =>
        {
            Volatile.Write(
                ref drainingNotifyTask,
                session.TrySendDrainingAsync("Server shutting down", callCancellationToken));
        });

        Task readerTask = Task.Run(
            () => ReadClientEventsLoopAsync(session, creditWindow, pending, stopAcceptingCts, readerCts.Token, callCancellationToken),
            CancellationToken.None);

        var workerContext = new ReceiveWorkerContext(endpoint, session, creditWindow, pending, effectiveBatchSize);
        Task[] workerTasks = Enumerable.Range(0, workerCount)
            .Select(_ => _receiveWorker.RunAsync(workerContext, stopAcceptingCts.Token, abortCts.Token))
            .ToArray();
        Task allWorkers = Task.WhenAll(workerTasks);

        try
        {
            await AwaitSessionDrainOrAbortAsync(
                allWorkers,
                readerTask,
                stopAcceptingCts,
                abortCts,
                pending,
                callCancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await stopAcceptingCts.CancelAsync().ConfigureAwait(false);
            await readerCts.CancelAsync().ConfigureAwait(false);
            if (!allWorkers.IsCompleted)
            {
                await abortCts.CancelAsync().ConfigureAwait(false);
                AbandonAllPending(pending);
                try
                {
                    await allWorkers.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected on stream abort.
                }
            }

            try
            {
                await readerTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Normal termination.
            }

            await shutdownReg.DisposeAsync().ConfigureAwait(false);
            await Volatile.Read(ref drainingNotifyTask).ConfigureAwait(false);

            _connectedStreams.TryRemove(streamId, out _);
            Interlocked.Decrement(ref _activeStreamCount);
            ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.EndpointName, ServiceBrokerDiagnostics.Components.Service, -1);
            LogClientDisconnected(_logger, init.ClientInstanceId, endpoint.EndpointName);
        }
    }

    private static void AbandonAllPending(ConcurrentDictionary<string, PendingDelivery> pending)
    {
        foreach (KeyValuePair<string, PendingDelivery> kvp in pending)
        {
            if (pending.TryRemove(kvp.Key, out PendingDelivery? expired))
            {
                expired.TrySetAbandoned();
            }
        }
    }

    private async Task ReadClientEventsLoopAsync(
        IConsumeDeliverySession session,
        CreditWindow creditWindow,
        ConcurrentDictionary<string, PendingDelivery> pending,
        CancellationTokenSource stopAcceptingCts,
        CancellationToken readerCancellationToken,
        CancellationToken callCancellationToken)
    {
        try
        {
            await foreach (ConsumeClientEvent clientEvent in session.ReadClientEventsAsync(readerCancellationToken).ConfigureAwait(false))
            {
                switch (clientEvent.Kind)
                {
                    case ConsumeClientEventKind.Credits:
                        if (clientEvent.AdditionalCredits > 0)
                        {
                            creditWindow.GrantFromClient(clientEvent.AdditionalCredits);
                        }

                        break;

                    case ConsumeClientEventKind.Ack:
                        if (clientEvent.Ack is not null
                            && pending.TryRemove(clientEvent.DeliveryId, out PendingDelivery? ackTarget))
                        {
                            ackTarget.TrySetAck(clientEvent.Ack);
                        }

                        break;

                    case ConsumeClientEventKind.Nack:
                        if (clientEvent.Nack is not null
                            && pending.TryRemove(clientEvent.DeliveryId, out PendingDelivery? nackTarget))
                        {
                            nackTarget.TrySetNack(clientEvent.Nack);
                        }

                        break;

                    case ConsumeClientEventKind.Heartbeat:
                        if (pending.TryGetValue(clientEvent.DeliveryId, out PendingDelivery? hbTarget))
                        {
                            DateTimeOffset? extended = hbTarget.TryExtendLease(_timeProvider.GetUtcNow(), _options.DeliveryLeaseTimeout);
                            if (extended.HasValue)
                            {
                                Interlocked.Increment(ref _leaseExtensionCount);
                                await session.SendLeaseExtendedAsync(
                                    clientEvent.DeliveryId,
                                    extended.Value,
                                    callCancellationToken).ConfigureAwait(false);
                            }
                        }

                        break;

                    case ConsumeClientEventKind.Drain:
                        await stopAcceptingCts.CancelAsync().ConfigureAwait(false);
                        break;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Expected on stream close or cancellation.
        }
        catch (IOException)
        {
            // Client disconnected abruptly.
        }
        finally
        {
            // Stream closed by client -> stop accepting and abort any unsettled deliveries so SQL rolls back cleanly
            await stopAcceptingCts.CancelAsync().ConfigureAwait(false);
            AbandonAllPending(pending);
        }
    }

    private async Task AwaitSessionDrainOrAbortAsync(
        Task allWorkers,
        Task readerTask,
        CancellationTokenSource stopAcceptingCts,
        CancellationTokenSource abortCts,
        ConcurrentDictionary<string, PendingDelivery> pending,
        CancellationToken callCancellationToken)
    {
        var stopAcceptingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using CancellationTokenRegistration stopAcceptingReg = stopAcceptingCts.Token.Register(
            static s => ((TaskCompletionSource)s!).TrySetResult(),
            stopAcceptingTcs);

        Task completed = await Task.WhenAny(allWorkers, readerTask, stopAcceptingTcs.Task).ConfigureAwait(false);

        if (completed == readerTask && !allWorkers.IsCompleted)
        {
            await stopAcceptingCts.CancelAsync().ConfigureAwait(false);
        }

        if (!allWorkers.IsCompleted)
        {
            try
            {
                await allWorkers.WaitAsync(_options.ShutdownTimeout, _timeProvider, callCancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                await abortCts.CancelAsync().ConfigureAwait(false);
                AbandonAllPending(pending);
                await allWorkers.ConfigureAwait(false);
            }
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ClientStreamConnected,
        EventName = "ClientStreamConnected",
        Level = LogLevel.Information,
        Message = "Client '{ClientInstanceId}' connected to endpoint '{EndpointName}' with {InitialCredits} initial credit(s).")]
    private static partial void LogClientConnected(ILogger logger, string clientInstanceId, string endpointName, int initialCredits);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ClientStreamDisconnected,
        EventName = "ClientStreamDisconnected",
        Level = LogLevel.Information,
        Message = "Client '{ClientInstanceId}' disconnected from endpoint '{EndpointName}'.")]
    private static partial void LogClientDisconnected(ILogger logger, string clientInstanceId, string endpointName);
}
