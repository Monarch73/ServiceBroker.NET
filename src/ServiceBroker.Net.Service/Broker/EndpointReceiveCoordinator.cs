using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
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
internal sealed partial class EndpointReceiveCoordinator : IEndpointReceiveCoordinator
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ReceivePipelineState _pipelineState;
    private readonly EndpointReceiveWorker _receiveWorker;
    private readonly SqlServerTransportOptions _options;
    private readonly IHostApplicationLifetime _hostLifetime;
    private readonly ITemporaryEndpointManager? _temporaryEndpointManager;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointReceiveCoordinator"/> class.
    /// </summary>
    public EndpointReceiveCoordinator(
        ITopologyStateProvider topologyStateProvider,
        ReceivePipelineState pipelineState,
        EndpointReceiveWorker receiveWorker,
        IOptions<SqlServerTransportOptions> options,
        IHostApplicationLifetime hostLifetime,
        ILogger<EndpointReceiveCoordinator>? logger = null,
        TimeProvider? timeProvider = null,
        ITemporaryEndpointManager? temporaryEndpointManager = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(pipelineState);
        ArgumentNullException.ThrowIfNull(receiveWorker);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(hostLifetime);

        _topologyStateProvider = topologyStateProvider;
        _pipelineState = pipelineState;
        _receiveWorker = receiveWorker;
        _options = options.Value;
        _hostLifetime = hostLifetime;
        _logger = logger ?? (ILogger)NullLogger<EndpointReceiveCoordinator>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _temporaryEndpointManager = temporaryEndpointManager;
    }

    /// <summary>Records an endpoint's poison rollback quarantine threshold (<c>1..4</c>, strictly below SQL Server's 5-rollback limit).</summary>
    public void SetPoisonRollbackThreshold(string endpointName, int threshold) =>
        _pipelineState.SetPoisonRollbackThreshold(endpointName, threshold);

    /// <summary>
    /// Runs a single bidirectional <c>ConsumeStream</c> session for a connected <c>ServiceBroker.Net.Client</c>.
    /// </summary>
    public async Task RunStreamSessionAsync(
        IConsumeDeliverySession session,
        CancellationToken callCancellationToken)
    {
        ArgumentNullException.ThrowIfNull(session);

        ConsumeSessionInit init = session.Init;
        EndpointTopologyModel endpoint;
        TimeSpan? temporaryOrphanTtl = null;
        if (init.IsTemporary)
        {
            if (_temporaryEndpointManager is null)
            {
                throw new InvalidOperationException("TemporaryEndpointManager is required for temporary ConsumeStream sessions.");
            }

            (EndpointTopologyModel Endpoint, TimeSpan OrphanTtl) resolved = await _temporaryEndpointManager
                .TryResolveActiveEndpointAsync(init.EndpointName, init.ClientInstanceId, init.Principal, callCancellationToken)
                .ConfigureAwait(false)
                ?? throw new ServiceBrokerConfigurationException(
                    $"Temporary endpoint '{init.EndpointName}' does not exist or is draining. Re-register before starting ConsumeStream.");

            endpoint = resolved.Endpoint;
            temporaryOrphanTtl = resolved.OrphanTtl;
        }
        else
        {
            endpoint = await _topologyStateProvider
                .RegisterEndpointAsync(init.EndpointName, cancellationToken: callCancellationToken)
                .ConfigureAwait(false);
        }

        if (init.AllowPipelinedBatchDelivery && init.InitialCredits > _options.MaxClientCreditsPerStream)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' requested {init.InitialCredits} initial credit(s) for pipelined batch delivery, " +
                $"which exceeds MaxClientCreditsPerStream ({_options.MaxClientCreditsPerStream}). " +
                "Increase SqlServerTransportOptions.MaxClientCreditsPerStream or reduce batch MessageLimit/ConcurrencyLimit.");
        }

        int initialCredits = Math.Clamp(
            init.InitialCredits <= 0 ? 1 : init.InitialCredits,
            1,
            _options.MaxClientCreditsPerStream);
        int batchSize = Math.Clamp(init.ReceiveBatchSize <= 0 ? 1 : init.ReceiveBatchSize, 1, SqlServiceBrokerTransport.MaxReceiveBatchSize);
        int effectiveBatchSize = Math.Min(batchSize, initialCredits);
        int workerCount = init.AllowPipelinedBatchDelivery
            ? Math.Clamp(
                Math.Min(initialCredits, Math.Max(_options.DialogPoolSize, initialCredits / effectiveBatchSize)),
                1,
                Math.Max(1, _options.MaxTotalSqlReceiveWorkers))
            : Math.Clamp(initialCredits / effectiveBatchSize, 1, Math.Max(1, _options.MaxTotalSqlReceiveWorkers));

        string streamId = Guid.CreateVersion7().ToString("N");
        _pipelineState.RegisterConnectedStream(new ConnectedClientStreamDto(
            StreamId: streamId,
            ClientInstanceId: init.ClientInstanceId,
            ApplicationName: init.ApplicationName,
            EndpointName: endpoint.EndpointName,
            InitialCredits: initialCredits,
            ReceiveBatchSize: effectiveBatchSize,
            ConnectedAtUtc: _timeProvider.GetUtcNow(),
            PrincipalId: init.Principal?.IsAuthenticated == true ? init.Principal.PrincipalId : null,
            AuthenticationScheme: init.Principal?.IsAuthenticated == true ? init.Principal.AuthenticationScheme : null));

        ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Service, +1);
        LogClientConnected(_logger, init.ClientInstanceId, endpoint.EndpointName, initialCredits);

        using var creditWindow = new CreditWindow(initialCredits);
        using var stopAcceptingCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken, _hostLifetime.ApplicationStopping);
        using var readerCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken);
        using var abortCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken);
        using var leaseRenewalCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken);
        var pending = new ConcurrentDictionary<string, PendingDelivery>(StringComparer.Ordinal);
        var leaseRenewalState = temporaryOrphanTtl.HasValue && _temporaryEndpointManager is not null
            ? new TemporaryLeaseRenewalState(
                _temporaryEndpointManager,
                init,
                endpoint.EndpointName,
                temporaryOrphanTtl.Value,
                _timeProvider)
            : null;

        if (leaseRenewalState is not null)
        {
            await leaseRenewalState.TryRenewNowAsync(force: true, callCancellationToken).ConfigureAwait(false);
        }

        Task leaseRenewalTask = leaseRenewalState is not null
            ? RunTemporaryLeaseRenewalLoopAsync(leaseRenewalState, leaseRenewalCts.Token)
            : Task.CompletedTask;

        // Notify client gracefully if server host begins shutting down
        Task drainingNotifyTask = Task.CompletedTask;
        CancellationTokenRegistration shutdownReg = _hostLifetime.ApplicationStopping.Register(() =>
        {
            Volatile.Write(
                ref drainingNotifyTask,
                session.TrySendDrainingAsync("Server shutting down", callCancellationToken));
        });

        Task readerTask = Task.Run(
            () => ReadClientEventsLoopAsync(session, creditWindow, pending, stopAcceptingCts, leaseRenewalState, readerCts.Token, callCancellationToken),
            CancellationToken.None);

        var workerContext = new ReceiveWorkerContext(
            endpoint,
            session,
            creditWindow,
            pending,
            effectiveBatchSize,
            OnAuthFault: () =>
            {
                try
                {
                    stopAcceptingCts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // Stream teardown already disposed stopAcceptingCts.
                }

                try
                {
                    abortCts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // Stream teardown already disposed abortCts.
                }

                AbandonAllPending(pending);
            },
            AllowPipelinedBatchDelivery: init.AllowPipelinedBatchDelivery);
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
            await leaseRenewalCts.CancelAsync().ConfigureAwait(false);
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

            try
            {
                await leaseRenewalTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Normal termination.
            }

            await shutdownReg.DisposeAsync().ConfigureAwait(false);
            await Volatile.Read(ref drainingNotifyTask).ConfigureAwait(false);

            _pipelineState.UnregisterConnectedStream(streamId);
            ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Service, -1);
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
        TemporaryLeaseRenewalState? leaseRenewalState,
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
                        if (leaseRenewalState is not null)
                        {
                            await leaseRenewalState.TryRenewNowAsync(force: false, callCancellationToken).ConfigureAwait(false);
                        }

                        if (pending.TryGetValue(clientEvent.DeliveryId, out PendingDelivery? hbTarget))
                        {
                            DateTimeOffset? extended = hbTarget.TryExtendLease(_timeProvider.GetUtcNow(), _options.DeliveryLeaseTimeout);
                            if (extended.HasValue)
                            {
                                _pipelineState.IncrementLeaseExtension();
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
                return;
            }
            catch (TimeoutException)
            {
                await abortCts.CancelAsync().ConfigureAwait(false);
                AbandonAllPending(pending);
            }
            catch (BrokerAuthorizationException)
            {
                // Re-inspect aggregate exceptions below so authorization denial always wins over sibling cancellations.
            }
            catch (OperationCanceledException) when (allWorkers.IsFaulted)
            {
                // Re-inspect aggregate exceptions below so authorization denial always wins over sibling cancellations.
            }
        }

        await AwaitAllWorkersPropagatingAuthzAsync(allWorkers).ConfigureAwait(false);
    }

    private static async Task AwaitAllWorkersPropagatingAuthzAsync(Task allWorkers)
    {
        if (!allWorkers.IsCompleted)
        {
            await allWorkers.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        if (allWorkers.IsFaulted && allWorkers.Exception is not null)
        {
            BrokerAuthorizationException? authzEx = allWorkers.Exception.InnerExceptions
                .OfType<BrokerAuthorizationException>()
                .FirstOrDefault();
            if (authzEx is not null)
            {
                ExceptionDispatchInfo.Capture(authzEx).Throw();
            }
        }

        await allWorkers.ConfigureAwait(false);
    }

    internal static TimeSpan ComputeLeaseRenewalInterval(TimeSpan orphanTtl) =>
        TimeSpan.FromSeconds(Math.Clamp(orphanTtl.TotalSeconds / 2.0, 0.25, 30.0));

    internal static TimeSpan ComputeHeartbeatRenewalInterval(TimeSpan orphanTtl) =>
        TimeSpan.FromSeconds(Math.Max(0.25, orphanTtl.TotalSeconds / 3.0));

    private static async Task RunTemporaryLeaseRenewalLoopAsync(
        TemporaryLeaseRenewalState renewalState,
        CancellationToken cancellationToken)
    {
        TimeSpan period = ComputeLeaseRenewalInterval(renewalState.OrphanTtl);
        using var timer = new PeriodicTimer(period, renewalState.TimeProvider);

        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                await renewalState.TryRenewNowAsync(force: true, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Normal stream teardown.
        }
    }

    private sealed class TemporaryLeaseRenewalState(
        ITemporaryEndpointManager manager,
        ConsumeSessionInit init,
        string endpointName,
        TimeSpan orphanTtl,
        TimeProvider timeProvider)
    {
        private readonly TimeSpan _minHeartbeatRenewalInterval = ComputeHeartbeatRenewalInterval(orphanTtl);
        private long _lastRenewalTimestamp;
        private int _hasRenewed;

        public TimeSpan OrphanTtl { get; } = orphanTtl;

        public TimeProvider TimeProvider { get; } = timeProvider;

        public async Task TryRenewNowAsync(bool force, CancellationToken cancellationToken)
        {
            if (!force && Volatile.Read(ref _hasRenewed) == 1)
            {
                TimeSpan elapsed = TimeProvider.GetElapsedTime(Volatile.Read(ref _lastRenewalTimestamp));
                if (elapsed < _minHeartbeatRenewalInterval)
                {
                    return;
                }
            }

            try
            {
                bool renewed = await manager
                    .RenewLeaseAsync(endpointName, init.ClientInstanceId, init.Principal, OrphanTtl, cancellationToken)
                    .ConfigureAwait(false);
                if (renewed)
                {
                    Volatile.Write(ref _lastRenewalTimestamp, TimeProvider.GetTimestamp());
                    Volatile.Write(ref _hasRenewed, 1);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Stream closing.
            }
            catch (Exception ex) when (SqlTransientErrorDetector.IsTransient(ex) || SqlTransientErrorDetector.IsSqlException(ex))
            {
                // Best-effort lease renewal; next timer tick will retry.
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
