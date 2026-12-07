using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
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
public sealed partial class EndpointReceiveCoordinator : IDisposable
{
    private readonly BrokerEngine _engine;
    private readonly IMessageSerializer _serializer;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly DeadLetterRouter _deadLetterRouter;
    private readonly DelayedRetryScheduler _delayedRetryScheduler;
    private readonly PoisonMessageGuard _poisonGuard;
    private readonly IHostApplicationLifetime _hostLifetime;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<EndpointReceiveCoordinator> _logger;
    private readonly SemaphoreSlim _globalWorkerSlots;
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
        BrokerEngine engine,
        IMessageSerializer serializer,
        ServiceBrokerSystemMessageHandler systemHandler,
        DeadLetterRouter deadLetterRouter,
        DelayedRetryScheduler delayedRetryScheduler,
        PoisonMessageGuard poisonGuard,
        IHostApplicationLifetime hostLifetime,
        ILogger<EndpointReceiveCoordinator> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        ArgumentNullException.ThrowIfNull(delayedRetryScheduler);
        ArgumentNullException.ThrowIfNull(poisonGuard);
        ArgumentNullException.ThrowIfNull(hostLifetime);
        ArgumentNullException.ThrowIfNull(logger);

        _engine = engine;
        _serializer = serializer;
        _systemHandler = systemHandler;
        _deadLetterRouter = deadLetterRouter;
        _delayedRetryScheduler = delayedRetryScheduler;
        _poisonGuard = poisonGuard;
        _hostLifetime = hostLifetime;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _globalWorkerSlots = new SemaphoreSlim(
            Math.Max(1, engine.Options.MaxTotalSqlReceiveWorkers),
            Math.Max(1, engine.Options.MaxTotalSqlReceiveWorkers));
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

    /// <summary>Returns <see langword="true"/> if <paramref name="endpointName"/> is currently flagged as disabled (<c>is_receive_enabled = 0</c>).</summary>
    public bool IsQueueDisabled(string endpointName) => _disabledQueues.ContainsKey(endpointName);

    /// <summary>Returns a snapshot of endpoint names currently flagged as disabled (<c>is_receive_enabled = 0</c>).</summary>
    public IReadOnlyList<string> GetDisabledEndpoints() => [.. _disabledQueues.Keys];

    /// <summary>Clears any stale runtime disabled-queue flag once SQL catalog confirms <c>is_receive_enabled = 1</c>.</summary>
    public void ClearQueueDisabled(string endpointName) => _disabledQueues.TryRemove(endpointName, out _);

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
            _poisonThresholds[endpointName] = Math.Clamp(threshold, 1, 4);
        }
    }

    /// <summary>
    /// Runs a single bidirectional gRPC <c>ConsumeStream</c> session for a connected <c>ServiceBroker.Net.Client</c>.
    /// </summary>
    internal async Task RunStreamSessionAsync(
        IAsyncStreamReader<ConsumeClientFrame> requestStream,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        CancellationToken callCancellationToken)
    {
        if (!await requestStream.MoveNext(callCancellationToken).ConfigureAwait(false))
        {
            return;
        }

        ConsumeClientFrame firstFrame = requestStream.Current;
        if (firstFrame.FrameCase != ConsumeClientFrame.FrameOneofCase.Init || firstFrame.Init is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "First ConsumeStream frame must be ConsumeStreamInit."));
        }

        ConsumeStreamInit init = firstFrame.Init;
        EndpointTopologyModel endpoint = await _engine
            .RegisterEndpointAsync(init.EndpointName, cancellationToken: callCancellationToken)
            .ConfigureAwait(false);

        int initialCredits = Math.Clamp(init.InitialCredits <= 0 ? 1 : init.InitialCredits, 1, 256);
        int batchSize = Math.Clamp(init.ReceiveBatchSize <= 0 ? 1 : init.ReceiveBatchSize, 1, SqlServiceBrokerTransport.MaxReceiveBatchSize);
        int effectiveBatchSize = Math.Min(batchSize, initialCredits);
        int workerCount = Math.Clamp(initialCredits / effectiveBatchSize, 1, Math.Max(1, _engine.Options.MaxTotalSqlReceiveWorkers));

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
        ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.EndpointName, "service", +1);
        LogClientConnected(_logger, init.ClientInstanceId, endpoint.EndpointName, initialCredits);

        using var creditWindow = new CreditWindow(initialCredits);
        using var writeLock = new SemaphoreSlim(1, 1);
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
                TrySendDrainingAsync(responseStream, writeLock, "Server shutting down", callCancellationToken));
        });

        // Start reader task processing client ACK / NACK / GrantCredits / Heartbeat / Drain frames
        Task readerTask = Task.Run(async () =>
        {
            try
            {
                while (await requestStream.MoveNext(readerCts.Token).ConfigureAwait(false))
                {
                    ConsumeClientFrame frame = requestStream.Current;
                    switch (frame.FrameCase)
                    {
                        case ConsumeClientFrame.FrameOneofCase.Credits:
                            if (frame.Credits.AdditionalCredits > 0)
                            {
                                creditWindow.GrantFromClient(frame.Credits.AdditionalCredits);
                            }

                            break;

                        case ConsumeClientFrame.FrameOneofCase.Ack:
                            if (pending.TryRemove(frame.Ack.DeliveryId, out PendingDelivery? ackTarget))
                            {
                                ackTarget.TrySetAck(frame.Ack);
                            }

                            break;

                        case ConsumeClientFrame.FrameOneofCase.Nack:
                            if (pending.TryRemove(frame.Nack.DeliveryId, out PendingDelivery? nackTarget))
                            {
                                nackTarget.TrySetNack(frame.Nack);
                            }

                            break;

                        case ConsumeClientFrame.FrameOneofCase.Heartbeat:
                            if (pending.TryGetValue(frame.Heartbeat.DeliveryId, out PendingDelivery? hbTarget))
                            {
                                DateTimeOffset? extended = hbTarget.TryExtendLease(_timeProvider.GetUtcNow(), _engine.Options.DeliveryLeaseTimeout);
                                if (extended.HasValue)
                                {
                                    Interlocked.Increment(ref _leaseExtensionCount);
                                    await WriteFrameAsync(
                                        responseStream,
                                        writeLock,
                                        new ConsumeServerFrame
                                        {
                                            LeaseExtended = new LeaseExtended
                                            {
                                                DeliveryId = frame.Heartbeat.DeliveryId,
                                                NewLeaseExpiresUnixMs = extended.Value.ToUnixTimeMilliseconds(),
                                            },
                                        },
                                        callCancellationToken).ConfigureAwait(false);
                                }
                            }

                            break;

                        case ConsumeClientFrame.FrameOneofCase.Drain:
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
        }, CancellationToken.None);

        // Spawn credit-gated SQL WAITFOR (RECEIVE) worker loops (capped globally by MaxTotalSqlReceiveWorkers)
        Task[] workerTasks = Enumerable.Range(0, workerCount)
            .Select(_ => RunReceiveWorkerLoopAsync(
                endpoint,
                effectiveBatchSize,
                creditWindow,
                writeLock,
                responseStream,
                pending,
                stopAcceptingCts.Token,
                abortCts.Token))
            .ToArray();

        Task allWorkers = Task.WhenAll(workerTasks);
        var stopAcceptingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using CancellationTokenRegistration stopAcceptingReg = stopAcceptingCts.Token.Register(
            static s => ((TaskCompletionSource)s!).TrySetResult(),
            stopAcceptingTcs);
        try
        {
            Task completed = await Task.WhenAny(allWorkers, readerTask, stopAcceptingTcs.Task).ConfigureAwait(false);

            if (completed == readerTask && !allWorkers.IsCompleted)
            {
                await stopAcceptingCts.CancelAsync().ConfigureAwait(false);
            }

            if (!allWorkers.IsCompleted)
            {
                try
                {
                    await allWorkers.WaitAsync(_engine.Options.ShutdownTimeout, _timeProvider, callCancellationToken).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    await abortCts.CancelAsync().ConfigureAwait(false);
                    AbandonAllPending(pending);
                    await allWorkers.ConfigureAwait(false);
                }
            }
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
            ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.EndpointName, "service", -1);
            LogClientDisconnected(_logger, init.ClientInstanceId, endpoint.EndpointName);
        }
    }

    private async Task RunReceiveWorkerLoopAsync(
        EndpointTopologyModel endpoint,
        int maxBatchSize,
        CreditWindow creditWindow,
        SemaphoreSlim writeLock,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        ConcurrentDictionary<string, PendingDelivery> pending,
        CancellationToken stopAcceptingToken,
        CancellationToken abortToken)
    {
        bool acquiredGlobalSlot = false;
        try
        {
            await _globalWorkerSlots.WaitAsync(stopAcceptingToken).ConfigureAwait(false);
            acquiredGlobalSlot = true;
            Interlocked.Increment(ref _activeSqlWorkerCount);
            ServiceBrokerMetrics.AdjustActiveSqlWorkers(endpoint.EndpointName, +1);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        int waitTimeoutMs = Math.Clamp((int)_engine.Options.ReceiveWaitTimeout.TotalMilliseconds, 500, 10_000);
        string schemaName = _engine.CurrentModel.SchemaName;
        SqlConnection? connection = null;
        int outageAttempt = 0;

        try
        {
            while (!stopAcceptingToken.IsCancellationRequested)
            {
                int acquiredCredits = 0;
                try
                {
                    await creditWindow.WaitAsync(stopAcceptingToken).ConfigureAwait(false);
                    acquiredCredits = 1;

                    // Greedily acquire up to maxBatchSize credits without blocking so RECEIVE TOP (@N) never exceeds client credit window
                    while (acquiredCredits < maxBatchSize && creditWindow.TryWaitZero())
                    {
                        acquiredCredits++;
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                int deliveredAppMessages = 0;
                try
                {
                    if (connection is null || connection.State != System.Data.ConnectionState.Open)
                    {
                        if (connection is not null)
                        {
                            await connection.DisposeAsync().ConfigureAwait(false);
                            connection = null;
                        }

                        connection = await _engine.ConnectionFactory
                            .CreateOpenConnectionAsync(stopAcceptingToken)
                            .ConfigureAwait(false);
                        await SavepointTransactionManager.EnsureXactAbortOffAsync(connection, stopAcceptingToken)
                            .ConfigureAwait(false);
                    }

                    await using var transaction = (SqlTransaction)await connection
                        .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, stopAcceptingToken)
                        .ConfigureAwait(false);

                    IReadOnlyList<ReceivedBrokerMessage> batch;
                    try
                    {
                        Interlocked.Increment(ref _totalSqlReceiveRoundTrips);
                        batch = await _engine.Transport.ReceiveBatchAsync(
                            connection,
                            transaction,
                            schemaName,
                            endpoint.QueueName,
                            batchSize: acquiredCredits,
                            waitTimeoutMs: waitTimeoutMs,
                            cancellationToken: stopAcceptingToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
                    {
                        await SafeRollbackAsync(transaction).ConfigureAwait(false);
                        break;
                    }
                    catch (SqlException) when (stopAcceptingToken.IsCancellationRequested)
                    {
                        await SafeRollbackAsync(transaction).ConfigureAwait(false);
                        break;
                    }

                    _disabledQueues.TryRemove(endpoint.EndpointName, out _);
                    if (outageAttempt > 0)
                    {
                        outageAttempt = 0;
                        LogConnectivityRecovered(_logger, endpoint.EndpointName);
                    }

                    if (batch.Count == 0)
                    {
                        await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
                        continue;
                    }

                    ServiceBrokerMetrics.RecordSqlReceiveBatchSize(endpoint.EndpointName, batch.Count);

                    bool countedAppBatch = false;
                    bool shouldRollbackOuter = false;
                    int poisonThreshold = _poisonThresholds.TryGetValue(endpoint.EndpointName, out int configuredThreshold)
                        ? configuredThreshold
                        : 3;
                    var committedMessageKeys = new List<(Guid Handle, long Seq)>(batch.Count);
                    var endedHandles = new HashSet<Guid>();
                    int appMessageIndex = 0;

                    foreach (ReceivedBrokerMessage message in batch)
                    {
                        if ((string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.EndDialog, StringComparison.Ordinal)
                                || string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.Error, StringComparison.Ordinal))
                            && endedHandles.Contains(message.ConversationHandle))
                        {
                            continue;
                        }

                        if (await _systemHandler.TryHandleAsync(
                                connection,
                                transaction,
                                message,
                                cancellationToken: abortToken).ConfigureAwait(false))
                        {
                            if (string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.EndDialog, StringComparison.Ordinal)
                                || string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.Error, StringComparison.Ordinal))
                            {
                                endedHandles.Add(message.ConversationHandle);
                            }

                            continue;
                        }

                        if (!countedAppBatch)
                        {
                            _receiveBatchCounts.AddOrUpdate(endpoint.EndpointName, 1, static (_, prev) => prev + 1);
                            countedAppBatch = true;
                        }

                        MessageEnvelope? parsedEnvelope = TryPeekEnvelope(message.MessageBody);
                        int redeliveryAttempt = ParseRedeliveryAttempt(parsedEnvelope);

                        // Tier 3: Pre-dispatch PoisonMessageGuard check (quarantines at threshold 3 < 5 before SQL disables queue; FR-039)
                        if (_poisonGuard.ShouldQuarantine(
                                message.ConversationHandle,
                                message.MessageSequenceNumber,
                                poisonThreshold,
                                out int rollbackCount,
                                out string? poisonReason))
                        {
                            var poisonFault = new FaultMetadata(
                                ExceptionType: typeof(InvalidOperationException).FullName!,
                                Message: poisonReason ?? $"Message quarantined after {rollbackCount} consecutive outer rollbacks/client aborts.",
                                StackTrace: null,
                                RetryAttempts: rollbackCount,
                                RedeliveryAttempts: redeliveryAttempt,
                                HostName: Environment.MachineName);

                            await _deadLetterRouter.SendToDeadLetterAsync(
                                _engine.CurrentModel,
                                endpoint,
                                connection,
                                transaction,
                                message,
                                parsedEnvelope,
                                DeadLetterReason.PoisonMessageQuarantined,
                                poisonFault,
                                abortToken).ConfigureAwait(false);

                            Interlocked.Increment(ref _quarantinedPoisonCount);
                            ServiceBrokerMetrics.RecordPoisonQuarantined(endpoint.EndpointName);
                            LogPoisonMessageQuarantined(_logger, endpoint.EndpointName, message.ConversationHandle, message.MessageSequenceNumber, rollbackCount);
                            committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                            continue;
                        }

                        // Establish per-message savepoint sb_msg_i so NACK routing commits with 0 SQL rollbacks (SPEC-07 §4)
                        string savepointName = string.Create(CultureInfo.InvariantCulture, $"sb_msg_{appMessageIndex++}");
                        await SavepointTransactionManager.SaveAsync(connection, transaction, savepointName, abortToken)
                            .ConfigureAwait(false);

                        deliveredAppMessages++;
                        creditWindow.MarkDelivered();
                        ServiceBrokerMetrics.RecordMessageReceived(endpoint.EndpointName, "service");
                        using Activity? receiveActivity = ServiceBrokerDiagnostics.StartServiceReceiveActivity(
                            endpoint.EndpointName,
                            parsedEnvelope,
                            message.ConversationHandle,
                            message.MessageBody.Length);

                        string deliveryId = Guid.CreateVersion7().ToString("N");
                        DateTimeOffset now = _timeProvider.GetUtcNow();
                        DateTimeOffset initialLeaseExpiry = now.Add(_engine.Options.DeliveryLeaseTimeout);
                        DateTimeOffset maxLeaseExpiry = now.Add(_engine.Options.MaxDeliveryLeaseDuration);

                        var delivery = new PendingDelivery(initialLeaseExpiry, maxLeaseExpiry);
                        pending[deliveryId] = delivery;

                        bool expectsResponse = parsedEnvelope is not null
                            && (!string.IsNullOrWhiteSpace(parsedEnvelope.ResponseService)
                                || (parsedEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                                    && string.Equals(kind, "request", StringComparison.OrdinalIgnoreCase)));

                        bool deliverySent = false;
                        try
                        {
                            var frame = new ConsumeServerFrame
                            {
                                Delivery = new DeliveredMessage
                                {
                                    DeliveryId = deliveryId,
                                    EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(message.MessageBody),
                                    ConversationGroupId = message.ConversationGroupId.ToString("D"),
                                    ConversationHandle = message.ConversationHandle.ToString("D"),
                                    MessageSequenceNumber = message.MessageSequenceNumber,
                                    ServiceName = message.ServiceName,
                                    ContractName = message.ContractName,
                                    RedeliveryAttempt = redeliveryAttempt,
                                    LeaseExpiresUnixMs = initialLeaseExpiry.ToUnixTimeMilliseconds(),
                                    ExpectsResponse = expectsResponse,
                                },
                            };

                            long deliveryStartedTimestamp = _timeProvider.GetTimestamp();
                            try
                            {
                                await WriteFrameAsync(responseStream, writeLock, frame, abortToken).ConfigureAwait(false);
                                deliverySent = true;
                            }
                            catch
                            {
                                creditWindow.TryReclaimOne();
                                throw;
                            }

                            DeliverySettlement settlement = await delivery
                                .WaitForSettlementAsync(_timeProvider, abortToken)
                                .ConfigureAwait(false);

                            TimeSpan slowThreshold = _engine.Options.SlowConsumerWarningThreshold;
                            if (slowThreshold > TimeSpan.Zero
                                && (settlement.Kind == SettlementKind.Ack || settlement.Kind == SettlementKind.Nack))
                            {
                                TimeSpan elapsed = _timeProvider.GetElapsedTime(deliveryStartedTimestamp);
                                if (elapsed >= slowThreshold)
                                {
                                    LogSlowConsumerDetected(_logger, endpoint.EndpointName, deliveryId, (long)elapsed.TotalMilliseconds, (long)slowThreshold.TotalMilliseconds);
                                }
                            }

                            if (settlement.Kind == SettlementKind.Ack && settlement.Ack is not null)
                            {
                                foreach (OutgoingMessage downstream in settlement.Ack.DownstreamSends)
                                {
                                    string targetServiceUri = _engine.ResolveTargetServiceUri(downstream.EndpointName);
                                    string? partitionKey = string.IsNullOrEmpty(downstream.PartitionKey)
                                        ? null
                                        : downstream.PartitionKey;
                                    await _engine.SendOnTransactionAsync(
                                        connection,
                                        transaction,
                                        targetServiceUri,
                                        downstream.EnvelopeJsonUtf8.Memory,
                                        partitionKey,
                                        abortToken).ConfigureAwait(false);
                                }

                                foreach (OutgoingMessage downstreamPublish in settlement.Ack.DownstreamPublishes)
                                {
                                    string? partitionKey = string.IsNullOrEmpty(downstreamPublish.PartitionKey)
                                        ? null
                                        : downstreamPublish.PartitionKey;
                                    await _engine.PublishOnTransactionAsync(
                                        connection,
                                        transaction,
                                        downstreamPublish.MessageTypes,
                                        downstreamPublish.EnvelopeJsonUtf8.Memory,
                                        partitionKey,
                                        abortToken).ConfigureAwait(false);
                                }

                                // Atomic Request/Response reply + graceful END CONVERSATION (ADR-009, FR-030)
                                if (settlement.Ack.ResponseEnvelopeJsonUtf8.Length > 0)
                                {
                                    try
                                    {
                                        await _engine.Transport.SendAsync(
                                            connection,
                                            transaction,
                                            message.ConversationHandle,
                                            _engine.CurrentModel.EnvelopeMessageTypeUri,
                                            settlement.Ack.ResponseEnvelopeJsonUtf8.Memory,
                                            abortToken).ConfigureAwait(false);
                                    }
                                    catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
                                    {
                                        // Caller timed out or cancelled and already closed its side (DI); still close responder side cleanly below.
                                    }

                                    try
                                    {
                                        await _engine.Transport.EndConversationAsync(
                                            connection,
                                            transaction,
                                            message.ConversationHandle,
                                            cancellationToken: abortToken).ConfigureAwait(false);
                                    }
                                    catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
                                    {
                                        // Already closed.
                                    }

                                    endedHandles.Add(message.ConversationHandle);
                                }

                                committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                            }
                            else if (settlement.Kind == SettlementKind.Nack && settlement.Nack is not null)
                            {
                                if (settlement.Nack.Action == NackAction.Discard)
                                {
                                    // Cleanly consume and discard (e.g., UnhandledMessagePolicy.Discard)
                                    committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                                }
                                else if (settlement.Nack.Action == NackAction.RequestFault && expectsResponse)
                                {
                                    if (!await SavepointTransactionManager.TryRollbackToSavepointAsync(connection, transaction, savepointName, abortToken).ConfigureAwait(false))
                                    {
                                        _poisonGuard.RecordFailure(message.ConversationHandle, message.MessageSequenceNumber, isDeadlock: false, "Doomed SQL transaction during RequestFault handling.");
                                        shouldRollbackOuter = true;
                                        break;
                                    }

                                    ReadOnlyMemory<byte> faultBytes = BuildRequestFaultEnvelopeBytes(
                                        parsedEnvelope,
                                        endpoint.ServiceUri,
                                        (DeliveryNack)settlement.Nack);

                                    try
                                    {
                                        await _engine.Transport.SendAsync(
                                            connection,
                                            transaction,
                                            message.ConversationHandle,
                                            _engine.CurrentModel.EnvelopeMessageTypeUri,
                                            faultBytes,
                                            abortToken).ConfigureAwait(false);
                                    }
                                    catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
                                    {
                                        // Caller timed out and already closed its side (DI); still close responder side cleanly below.
                                    }

                                    try
                                    {
                                        await _engine.Transport.EndConversationAsync(
                                            connection,
                                            transaction,
                                            message.ConversationHandle,
                                            cancellationToken: abortToken).ConfigureAwait(false);
                                    }
                                    catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
                                    {
                                        // Already closed.
                                    }

                                    endedHandles.Add(message.ConversationHandle);

                                    committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                                }
                                else if (settlement.Nack.Action == NackAction.DelayedRedelivery && parsedEnvelope is not null)
                                {
                                    // Tier 2: Roll back savepoint -> schedule native BEGIN CONVERSATION TIMER -> commit outer tx (0 SQL rollbacks; FR-037)
                                    if (!await SavepointTransactionManager.TryRollbackToSavepointAsync(connection, transaction, savepointName, abortToken).ConfigureAwait(false))
                                    {
                                        _poisonGuard.RecordFailure(message.ConversationHandle, message.MessageSequenceNumber, isDeadlock: false, "Doomed SQL transaction during DelayedRedelivery scheduling.");
                                        shouldRollbackOuter = true;
                                        break;
                                    }

                                    await _delayedRetryScheduler.ScheduleAsync(
                                        _engine.CurrentModel,
                                        endpoint,
                                        connection,
                                        transaction,
                                        parsedEnvelope,
                                        settlement.Nack.DelaySeconds,
                                        settlement.Nack.RetryAttempts,
                                        abortToken).ConfigureAwait(false);

                                    committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                                }
                                else
                                {
                                    // Tier 4: Roll back savepoint -> route structured DeadLetterEnvelope to native DLQ -> commit outer tx (0 SQL rollbacks; FR-038)
                                    if (!await SavepointTransactionManager.TryRollbackToSavepointAsync(connection, transaction, savepointName, abortToken).ConfigureAwait(false))
                                    {
                                        _poisonGuard.RecordFailure(message.ConversationHandle, message.MessageSequenceNumber, isDeadlock: false, "Doomed SQL transaction during DeadLetter routing.");
                                        shouldRollbackOuter = true;
                                        break;
                                    }

                                    DeadLetterReason dlqReason = ResolveDeadLetterReason(
                                        settlement.Nack.DeadLetterReason,
                                        parsedEnvelope is not null);

                                    var fault = new FaultMetadata(
                                        ExceptionType: string.IsNullOrWhiteSpace(settlement.Nack.ExceptionType)
                                            ? typeof(InvalidOperationException).FullName!
                                            : settlement.Nack.ExceptionType,
                                        Message: string.IsNullOrWhiteSpace(settlement.Nack.FaultMessage)
                                            ? "Consumer faulted message."
                                            : settlement.Nack.FaultMessage,
                                        StackTrace: string.IsNullOrWhiteSpace(settlement.Nack.StackTrace) ? null : settlement.Nack.StackTrace,
                                        RetryAttempts: settlement.Nack.RetryAttempts,
                                        RedeliveryAttempts: redeliveryAttempt,
                                        HostName: string.IsNullOrWhiteSpace(settlement.Nack.ClientHostName)
                                            ? Environment.MachineName
                                            : settlement.Nack.ClientHostName);

                                    await _deadLetterRouter.SendToDeadLetterAsync(
                                        _engine.CurrentModel,
                                        endpoint,
                                        connection,
                                        transaction,
                                        message,
                                        parsedEnvelope,
                                        dlqReason,
                                        fault,
                                        abortToken).ConfigureAwait(false);

                                    committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                                }
                            }
                            else if (settlement.Kind == SettlementKind.LeaseExpired)
                            {
                                // Lease expired without settlement/heartbeat -> reclaim credit, record poison rollback, log EventId 2003, roll back SQL tx cleanly (FR-046, NFR-001)
                                creditWindow.TryReclaimOne();
                                Interlocked.Increment(ref _leaseExpirationCount);
                                ServiceBrokerMetrics.RecordLeaseExpired(endpoint.EndpointName);
                                _poisonGuard.RecordFailure(
                                    message.ConversationHandle,
                                    message.MessageSequenceNumber,
                                    isDeadlock: false,
                                    $"Delivery lease expired after {(int)_engine.Options.DeliveryLeaseTimeout.TotalSeconds}s without client settlement.");
                                LogDeliveryLeaseExpired(_logger, endpoint.EndpointName, deliveryId, (int)_engine.Options.DeliveryLeaseTimeout.TotalSeconds);
                                shouldRollbackOuter = true;
                                break;
                            }
                            else
                            {
                                // Abandoned / client crash / gRPC stream drop -> reclaim credit, record poison rollback & roll back SQL tx (FR-039, NFR-001)
                                creditWindow.TryReclaimOne();
                                _poisonGuard.RecordFailure(
                                    message.ConversationHandle,
                                    message.MessageSequenceNumber,
                                    isDeadlock: false,
                                    "Client disconnected or aborted stream before settling delivery.");
                                shouldRollbackOuter = true;
                                break;
                            }
                        }
                        catch (SqlException sqlEx)
                        {
                            _poisonGuard.RecordFailure(
                                message.ConversationHandle,
                                message.MessageSequenceNumber,
                                isDeadlock: SqlTransientErrorDetector.IsDeadlock(sqlEx),
                                $"SQL error {sqlEx.Number}: {sqlEx.Message}");
                            throw;
                        }
                        catch (Exception ex) when (deliverySent && ex is not OutOfMemoryException and not OperationCanceledException)
                        {
                            _poisonGuard.RecordFailure(
                                message.ConversationHandle,
                                message.MessageSequenceNumber,
                                isDeadlock: false,
                                $"{ex.GetType().Name}: {ex.Message}");
                            throw;
                        }
                        finally
                        {
                            pending.TryRemove(deliveryId, out _);
                        }
                    }

                    if (shouldRollbackOuter)
                    {
                        await SafeRollbackAsync(transaction).ConfigureAwait(false);
                    }
                    else
                    {
                        await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
                        foreach ((Guid handle, long seq) in committedMessageKeys)
                        {
                            _poisonGuard.Clear(handle, seq);
                        }
                    }
                }
                catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (SqlException) when (stopAcceptingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    bool isQueueDisabled = ex is SqlException qdEx && qdEx.Number == SqlTransientErrorDetector.QueueDisabledErrorNumber;
                    bool isDeadlock = ex is SqlException sqlEx && SqlTransientErrorDetector.IsDeadlock(sqlEx);

                    if (isQueueDisabled)
                    {
                        _disabledQueues[endpoint.EndpointName] = _timeProvider.GetUtcNow();
                        Interlocked.Increment(ref _queueDisabledDetectionCount);
                        ServiceBrokerMetrics.RecordQueueDisabled(endpoint.EndpointName);
                        LogQueueDisabledDetected(_logger, endpoint.EndpointName, endpoint.QueueName);
                    }

                    if (connection is not null)
                    {
                        if (SqlTransientErrorDetector.ShouldClearConnectionPool(ex))
                        {
                            try
                            {
                                SqlConnection.ClearPool(connection);
                            }
                            catch (InvalidOperationException)
                            {
                                // Best-effort pool scrub on broken socket.
                            }
                        }

                        await connection.DisposeAsync().ConfigureAwait(false);
                        connection = null;
                    }

                    TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                        outageAttempt,
                        _engine.Options.SqlReconnectMinDelay,
                        _engine.Options.SqlReconnectMaxDelay,
                        isDeadlock);
                    outageAttempt++;

                    if (!isQueueDisabled)
                    {
                        LogReceiveWorkerError(_logger, endpoint.EndpointName, (int)delay.TotalMilliseconds, ex);
                    }

                    try
                    {
                        await Task.Delay(delay, _timeProvider, stopAcceptingToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
                finally
                {
                    // Return any unused credits (e.g., empty WAITFOR timeout, system messages, or partial batch)
                    int unusedCredits = acquiredCredits - deliveredAppMessages;
                    if (unusedCredits > 0)
                    {
                        creditWindow.ReturnUnused(unusedCredits);
                    }
                }
            }
        }
        finally
        {
            if (connection is not null)
            {
                await connection.DisposeAsync().ConfigureAwait(false);
            }

            if (acquiredGlobalSlot)
            {
                Interlocked.Decrement(ref _activeSqlWorkerCount);
                ServiceBrokerMetrics.AdjustActiveSqlWorkers(endpoint.EndpointName, -1);
                _globalWorkerSlots.Release();
            }
        }
    }

    private static int ParseRedeliveryAttempt(MessageEnvelope? envelope)
    {
        if (envelope is not null
            && envelope.Headers.TryGetValue(ServiceBrokerHeaders.RedeliveryCount, out string? raw)
            && int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out int count)
            && count > 0)
        {
            return count;
        }

        return 0;
    }

    private MessageEnvelope? TryPeekEnvelope(ReadOnlyMemory<byte> messageBody)
    {
        try
        {
            return _serializer.DeserializeEnvelope(messageBody);
        }
        catch (Exception ex) when (ex is MessageSerializationException or MessageTooLargeException)
        {
            return null;
        }
    }

    private ReadOnlyMemory<byte> BuildRequestFaultEnvelopeBytes(
        MessageEnvelope? requestEnvelope,
        string responderServiceUri,
        DeliveryNack nack)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        Guid requestMessageId = requestEnvelope?.MessageId ?? Guid.Empty;
        string exceptionType = string.IsNullOrWhiteSpace(nack.ExceptionType)
            ? typeof(InvalidOperationException).FullName!
            : nack.ExceptionType;
        string faultMessage = string.IsNullOrWhiteSpace(nack.FaultMessage)
            ? "The remote consumer failed to process the request."
            : nack.FaultMessage;
        string? errorCode = string.IsNullOrWhiteSpace(nack.FaultErrorCode) ? null : nack.FaultErrorCode;

        var faultPayload = new RequestFaultPayload(requestMessageId, now, exceptionType, faultMessage, errorCode);
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.MessageKind] = "fault",
            [ServiceBrokerHeaders.FaultExceptionType] = exceptionType,
            [ServiceBrokerHeaders.FaultMessage] = faultMessage,
        };

        var faultEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = ReplyEndpointManager.RequestFaultMessageTypeUrn,
            MessageTypes = [ReplyEndpointManager.RequestFaultMessageTypeUrn],
            SchemaVersion = 1,
            CorrelationId = requestEnvelope?.CorrelationId ?? requestMessageId,
            CausationId = requestMessageId,
            ConversationId = requestEnvelope?.ConversationId,
            SentAt = now,
            SourceService = responderServiceUri,
            DestinationService = requestEnvelope?.ResponseService,
            ContentType = _serializer.ContentType,
            Headers = headers,
            Payload = _serializer.SerializePayload(faultPayload, typeof(RequestFaultPayload)),
        };

        return _serializer.SerializeEnvelope(faultEnvelope);
    }

    private static async Task WriteFrameAsync(
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        SemaphoreSlim writeLock,
        ConsumeServerFrame frame,
        CancellationToken cancellationToken)
    {
        await writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await responseStream.WriteAsync(frame, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            writeLock.Release();
        }
    }

    private static async Task TrySendDrainingAsync(
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        SemaphoreSlim writeLock,
        string reason,
        CancellationToken cancellationToken)
    {
        try
        {
            await WriteFrameAsync(
                responseStream,
                writeLock,
                new ConsumeServerFrame { Draining = new ServerDraining { Reason = reason } },
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException or IOException or RpcException or ObjectDisposedException)
        {
            // Stream already closed.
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

    internal static DeadLetterReason ResolveDeadLetterReason(int rawReason, bool hasParsedEnvelope)
    {
        if (rawReason > 0 && Enum.IsDefined(typeof(DeadLetterReason), rawReason))
        {
            return (DeadLetterReason)rawReason;
        }

        return hasParsedEnvelope ? DeadLetterReason.NonRetryableException : DeadLetterReason.DeserializationFailed;
    }

    private static async Task SafeRollbackAsync(SqlTransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // Already rolled back or connection closed.
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _globalWorkerSlots.Dispose();
    }

    [LoggerMessage(
        EventId = 1002,
        EventName = "ClientStreamConnected",
        Level = LogLevel.Information,
        Message = "Client '{ClientInstanceId}' connected to endpoint '{EndpointName}' with {InitialCredits} initial credit(s).")]
    private static partial void LogClientConnected(ILogger logger, string clientInstanceId, string endpointName, int initialCredits);

    [LoggerMessage(
        EventId = 1003,
        EventName = "ClientStreamDisconnected",
        Level = LogLevel.Information,
        Message = "Client '{ClientInstanceId}' disconnected from endpoint '{EndpointName}'.")]
    private static partial void LogClientDisconnected(ILogger logger, string clientInstanceId, string endpointName);

    [LoggerMessage(
        EventId = 4001,
        EventName = "TransientOutageDetected",
        Level = LogLevel.Warning,
        Message = "SQL receive worker for endpoint '{EndpointName}' encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogReceiveWorkerError(ILogger logger, string endpointName, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = 4002,
        EventName = "ConnectivityRecovered",
        Level = LogLevel.Information,
        Message = "SQL receive worker for endpoint '{EndpointName}' recovered connectivity cleanly.")]
    private static partial void LogConnectivityRecovered(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = 2003,
        EventName = "DeliveryLeaseExpired",
        Level = LogLevel.Warning,
        Message = "Delivery '{DeliveryId}' on endpoint '{EndpointName}' exceeded its delivery lease ({LeaseTimeoutSeconds}s); rolling back SQL transaction for redelivery.")]
    private static partial void LogDeliveryLeaseExpired(ILogger logger, string endpointName, string deliveryId, int leaseTimeoutSeconds);

    [LoggerMessage(
        EventId = 2004,
        EventName = "SlowConsumerDetected",
        Level = LogLevel.Warning,
        Message = "Consumer for endpoint '{EndpointName}' took {ElapsedMs} ms to settle delivery '{DeliveryId}' (threshold: {ThresholdMs} ms).")]
    private static partial void LogSlowConsumerDetected(ILogger logger, string endpointName, string deliveryId, long elapsedMs, long thresholdMs);

    [LoggerMessage(
        EventId = 5001,
        EventName = "QueueDisabledDetected",
        Level = LogLevel.Critical,
        Message = "Service Broker queue '{QueueName}' for endpoint '{EndpointName}' is disabled (SQL error 9617 / is_receive_enabled = 0). Inspect poison messages and re-enable via ALTER QUEUE WITH STATUS = ON.")]
    private static partial void LogQueueDisabledDetected(ILogger logger, string endpointName, string queueName);

    [LoggerMessage(
        EventId = 5002,
        EventName = "PoisonMessageQuarantined",
        Level = LogLevel.Critical,
        Message = "PoisonMessageGuard quarantined message (Handle={ConversationHandle}, Seq={MessageSequenceNumber}) on endpoint '{EndpointName}' to native DLQ after {RollbackCount} consecutive rollbacks.")]
    private static partial void LogPoisonMessageQuarantined(ILogger logger, string endpointName, Guid conversationHandle, long messageSequenceNumber, int rollbackCount);

    internal sealed class CreditWindow : IDisposable
    {
        private readonly Lock _gate = new();
        private readonly SemaphoreSlim _semaphore;
        private int _outstanding;

        public CreditWindow(int initialCredits)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCredits);
            _semaphore = new SemaphoreSlim(initialCredits, int.MaxValue);
        }

        public int CurrentAvailable => _semaphore.CurrentCount;

        public int OutstandingCount
        {
            get
            {
                lock (_gate)
                {
                    return _outstanding;
                }
            }
        }

        public Task WaitAsync(CancellationToken cancellationToken) => _semaphore.WaitAsync(cancellationToken);

        public bool TryWaitZero() => _semaphore.Wait(0);

        public void MarkDelivered()
        {
            lock (_gate)
            {
                _outstanding++;
            }
        }

        public int GrantFromClient(int additionalCredits)
        {
            if (additionalCredits <= 0)
            {
                return 0;
            }

            int granted;
            lock (_gate)
            {
                if (_outstanding <= 0)
                {
                    return 0;
                }

                granted = Math.Min(additionalCredits, _outstanding);
                _outstanding -= granted;
            }

            if (granted > 0)
            {
                _semaphore.Release(granted);
            }

            return granted;
        }

        public bool TryReclaimOne()
        {
            lock (_gate)
            {
                if (_outstanding <= 0)
                {
                    return false;
                }

                _outstanding--;
            }

            _semaphore.Release(1);
            return true;
        }

        public void ReturnUnused(int unusedCredits)
        {
            if (unusedCredits > 0)
            {
                _semaphore.Release(unusedCredits);
            }
        }

        public void Dispose() => _semaphore.Dispose();
    }

    internal enum SettlementKind
    {
        Ack,
        Nack,
        Abandoned,
        LeaseExpired,
    }

    internal sealed record DeliverySettlement(SettlementKind Kind, DeliveryAck? Ack = null, DeliveryNack? Nack = null);

    internal sealed class PendingDelivery(DateTimeOffset leaseExpiresAt, DateTimeOffset maxLeaseExpiry)
    {
        private readonly Lock _leaseLock = new();
        private readonly TaskCompletionSource<DeliverySettlement> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private DateTimeOffset _leaseExpiresAt = leaseExpiresAt;

        public void TrySetAck(DeliveryAck ack) => _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Ack, Ack: ack));

        public void TrySetNack(DeliveryNack nack) => _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Nack, Nack: nack));

        public void TrySetAbandoned() => _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Abandoned));

        public DateTimeOffset? TryExtendLease(DateTimeOffset utcNow, TimeSpan extension)
        {
            lock (_leaseLock)
            {
                if (_tcs.Task.IsCompleted || utcNow >= maxLeaseExpiry || utcNow >= _leaseExpiresAt)
                {
                    return null;
                }

                DateTimeOffset candidate = utcNow.Add(extension);
                _leaseExpiresAt = candidate > maxLeaseExpiry ? maxLeaseExpiry : candidate;
                return _leaseExpiresAt;
            }
        }

        public async Task<DeliverySettlement> WaitForSettlementAsync(TimeProvider timeProvider, CancellationToken abortToken)
        {
            while (true)
            {
                if (_tcs.Task.IsCompleted)
                {
                    return await _tcs.Task.ConfigureAwait(false);
                }

                DateTimeOffset currentExpiry = default;
                bool expiredImmediately = false;
                lock (_leaseLock)
                {
                    if (_tcs.Task.IsCompleted)
                    {
                        expiredImmediately = true;
                    }
                    else
                    {
                        currentExpiry = _leaseExpiresAt;
                        if (timeProvider.GetUtcNow() >= currentExpiry)
                        {
                            _tcs.TrySetResult(new DeliverySettlement(SettlementKind.LeaseExpired));
                            expiredImmediately = true;
                        }
                    }
                }

                if (expiredImmediately)
                {
                    return await _tcs.Task.ConfigureAwait(false);
                }

                TimeSpan remaining = currentExpiry - timeProvider.GetUtcNow();
                if (remaining <= TimeSpan.Zero)
                {
                    lock (_leaseLock)
                    {
                        if (!_tcs.Task.IsCompleted && timeProvider.GetUtcNow() >= _leaseExpiresAt)
                        {
                            _tcs.TrySetResult(new DeliverySettlement(SettlementKind.LeaseExpired));
                        }
                    }

                    if (_tcs.Task.IsCompleted)
                    {
                        return await _tcs.Task.ConfigureAwait(false);
                    }

                    continue;
                }

                try
                {
                    return await _tcs.Task.WaitAsync(remaining, timeProvider, abortToken).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    bool shouldReturn = false;
                    lock (_leaseLock)
                    {
                        if (_tcs.Task.IsCompleted)
                        {
                            shouldReturn = true;
                        }
                        else if (timeProvider.GetUtcNow() >= _leaseExpiresAt)
                        {
                            _tcs.TrySetResult(new DeliverySettlement(SettlementKind.LeaseExpired));
                            shouldReturn = true;
                        }
                    }

                    if (shouldReturn)
                    {
                        return await _tcs.Task.ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException)
                {
                    _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Abandoned));
                    return await _tcs.Task.ConfigureAwait(false);
                }
            }
        }
    }
}
