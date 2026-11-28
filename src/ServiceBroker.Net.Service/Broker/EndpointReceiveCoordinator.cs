using System.Collections.Concurrent;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages credit-gated SQL <c>WAITFOR (RECEIVE TOP (@batchSize))</c> loops bound to connected gRPC <c>ConsumeStream</c> sessions,
/// holding each SQL transaction open until explicit client <c>ACK</c>/<c>NACK</c>, disconnect, or lease expiry (<c>ADR-011</c>, <c>FR-020</c>, <c>FR-021</c>, <c>FR-024</c>, <c>FR-046</c>).
/// </summary>
public sealed partial class EndpointReceiveCoordinator : IDisposable
{
    private readonly BrokerEngine _engine;
    private readonly IMessageSerializer _serializer;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly IHostApplicationLifetime _hostLifetime;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<EndpointReceiveCoordinator> _logger;
    private readonly SemaphoreSlim _globalWorkerSlots;
    private readonly ConcurrentDictionary<string, long> _receiveBatchCounts = new(StringComparer.OrdinalIgnoreCase);
    private long _leaseExtensionCount;
    private long _leaseExpirationCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointReceiveCoordinator"/> class.
    /// </summary>
    public EndpointReceiveCoordinator(
        BrokerEngine engine,
        IMessageSerializer serializer,
        ServiceBrokerSystemMessageHandler systemHandler,
        IHostApplicationLifetime hostLifetime,
        ILogger<EndpointReceiveCoordinator> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(hostLifetime);
        ArgumentNullException.ThrowIfNull(logger);

        _engine = engine;
        _serializer = serializer;
        _systemHandler = systemHandler;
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

        LogClientConnected(_logger, init.ClientInstanceId, endpoint.EndpointName, initialCredits);

        using var credits = new SemaphoreSlim(initialCredits, int.MaxValue);
        using var writeLock = new SemaphoreSlim(1, 1);
        using var stopAcceptingCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken, _hostLifetime.ApplicationStopping);
        using var readerCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken);
        using var abortCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken);
        var pending = new ConcurrentDictionary<string, PendingDelivery>(StringComparer.Ordinal);

        // Notify client gracefully if server host begins shutting down
        using CancellationTokenRegistration shutdownReg = _hostLifetime.ApplicationStopping.Register(() =>
        {
            _ = TrySendDrainingAsync(responseStream, writeLock, "Server shutting down", callCancellationToken);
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
                                credits.Release(frame.Credits.AdditionalCredits);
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
                foreach (KeyValuePair<string, PendingDelivery> kvp in pending)
                {
                    if (pending.TryRemove(kvp.Key, out PendingDelivery? abandoned))
                    {
                        abandoned.TrySetAbandoned();
                    }
                }
            }
        }, CancellationToken.None);

        // Spawn credit-gated SQL WAITFOR (RECEIVE) worker loops (capped globally by MaxTotalSqlReceiveWorkers)
        Task[] workerTasks = Enumerable.Range(0, workerCount)
            .Select(_ => RunReceiveWorkerLoopAsync(
                endpoint,
                effectiveBatchSize,
                credits,
                writeLock,
                responseStream,
                pending,
                stopAcceptingCts.Token,
                abortCts.Token))
            .ToArray();

        try
        {
            Task allWorkers = Task.WhenAll(workerTasks);
            Task completed = await Task.WhenAny(allWorkers, readerTask).ConfigureAwait(false);

            if (completed == readerTask && !allWorkers.IsCompleted)
            {
                await stopAcceptingCts.CancelAsync().ConfigureAwait(false);
            }

            if (!allWorkers.IsCompleted)
            {
                using var drainTimer = new CancellationTokenSource(_engine.Options.ShutdownTimeout);
                try
                {
                    await allWorkers.WaitAsync(drainTimer.Token).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    await abortCts.CancelAsync().ConfigureAwait(false);
                    foreach (KeyValuePair<string, PendingDelivery> kvp in pending)
                    {
                        if (pending.TryRemove(kvp.Key, out PendingDelivery? expired))
                        {
                            expired.TrySetAbandoned();
                        }
                    }

                    await allWorkers.ConfigureAwait(false);
                }
            }
        }
        finally
        {
            await stopAcceptingCts.CancelAsync().ConfigureAwait(false);
            await readerCts.CancelAsync().ConfigureAwait(false);
            try
            {
                await readerTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Normal termination.
            }

            LogClientDisconnected(_logger, init.ClientInstanceId, endpoint.EndpointName);
        }
    }

    private async Task RunReceiveWorkerLoopAsync(
        EndpointTopologyModel endpoint,
        int maxBatchSize,
        SemaphoreSlim credits,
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
                    await credits.WaitAsync(stopAcceptingToken).ConfigureAwait(false);
                    acquiredCredits = 1;

                    // Greedily acquire up to maxBatchSize credits without blocking so RECEIVE TOP (@N) never exceeds client credit window
                    while (acquiredCredits < maxBatchSize && credits.Wait(0))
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
                    }

                    await using var transaction = (SqlTransaction)await connection
                        .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, stopAcceptingToken)
                        .ConfigureAwait(false);

                    IReadOnlyList<ReceivedBrokerMessage> batch;
                    try
                    {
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

                    bool countedAppBatch = false;
                    bool shouldRollbackOuter = false;

                    foreach (ReceivedBrokerMessage message in batch)
                    {
                        if (await _systemHandler.TryHandleAsync(
                                connection,
                                transaction,
                                message,
                                cancellationToken: abortToken).ConfigureAwait(false))
                        {
                            continue;
                        }

                        if (!countedAppBatch)
                        {
                            _receiveBatchCounts.AddOrUpdate(endpoint.EndpointName, 1, static (_, prev) => prev + 1);
                            countedAppBatch = true;
                        }

                        deliveredAppMessages++;
                        string deliveryId = Guid.CreateVersion7().ToString("N");
                        DateTimeOffset now = _timeProvider.GetUtcNow();
                        DateTimeOffset initialLeaseExpiry = now.Add(_engine.Options.DeliveryLeaseTimeout);
                        DateTimeOffset maxLeaseExpiry = now.Add(_engine.Options.MaxDeliveryLeaseDuration);

                        var delivery = new PendingDelivery(initialLeaseExpiry, maxLeaseExpiry);
                        pending[deliveryId] = delivery;

                        MessageEnvelope? parsedEnvelope = TryPeekEnvelope(message.MessageBody);
                        bool expectsResponse = parsedEnvelope is not null
                            && (!string.IsNullOrWhiteSpace(parsedEnvelope.ResponseService)
                                || (parsedEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                                    && string.Equals(kind, "request", StringComparison.OrdinalIgnoreCase)));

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
                                    RedeliveryAttempt = 0,
                                    LeaseExpiresUnixMs = initialLeaseExpiry.ToUnixTimeMilliseconds(),
                                    ExpectsResponse = expectsResponse,
                                },
                            };

                            await WriteFrameAsync(responseStream, writeLock, frame, abortToken).ConfigureAwait(false);

                            DeliverySettlement settlement = await delivery
                                .WaitForSettlementAsync(_timeProvider, abortToken)
                                .ConfigureAwait(false);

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
                                }
                            }
                            else if (settlement.Kind == SettlementKind.Nack && settlement.Nack is not null)
                            {
                                if (settlement.Nack.Action == NackAction.Discard)
                                {
                                    // Cleanly consume and discard (e.g., UnhandledMessagePolicy.Discard)
                                }
                                else if (settlement.Nack.Action == NackAction.RequestFault && expectsResponse)
                                {
                                    // Fast remote Request/Response fault propagation + clean dialog close (FR-031, ADR-009)
                                    ReadOnlyMemory<byte> faultBytes = BuildRequestFaultEnvelopeBytes(
                                        parsedEnvelope,
                                        endpoint.ServiceUri,
                                        settlement.Nack);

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
                                }
                                else
                                {
                                    // Phase 9 adds full savepoint DLQ & DialogTimer routing; rollback safely for now
                                    shouldRollbackOuter = true;
                                    break;
                                }
                            }
                            else if (settlement.Kind == SettlementKind.LeaseExpired)
                            {
                                // Lease expired without settlement/heartbeat -> log EventId 2003 and roll back SQL tx cleanly (FR-046, NFR-001)
                                Interlocked.Increment(ref _leaseExpirationCount);
                                LogDeliveryLeaseExpired(_logger, endpoint.EndpointName, deliveryId, (int)_engine.Options.DeliveryLeaseTimeout.TotalSeconds);
                                shouldRollbackOuter = true;
                                break;
                            }
                            else
                            {
                                // Abandoned / client disconnected -> rollback so SQL retains message (NFR-001)
                                shouldRollbackOuter = true;
                                break;
                            }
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
                    }
                }
                catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    bool isDeadlock = ex is SqlException sqlEx && SqlTransientErrorDetector.IsDeadlock(sqlEx);
                    if (connection is not null)
                    {
                        try
                        {
                            SqlConnection.ClearPool(connection);
                        }
                        catch (InvalidOperationException)
                        {
                            // Best-effort pool scrub on broken socket.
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

                    LogReceiveWorkerError(_logger, endpoint.EndpointName, (int)delay.TotalMilliseconds, ex);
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
                        credits.Release(unusedCredits);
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
                _globalWorkerSlots.Release();
            }
        }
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
        catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException or IOException or RpcException)
        {
            // Stream already closed.
        }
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
        Level = LogLevel.Information,
        Message = "Client '{ClientInstanceId}' connected to endpoint '{EndpointName}' with {InitialCredits} initial credit(s).")]
    private static partial void LogClientConnected(ILogger logger, string clientInstanceId, string endpointName, int initialCredits);

    [LoggerMessage(
        EventId = 1003,
        Level = LogLevel.Information,
        Message = "Client '{ClientInstanceId}' disconnected from endpoint '{EndpointName}'.")]
    private static partial void LogClientDisconnected(ILogger logger, string clientInstanceId, string endpointName);

    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Warning,
        Message = "SQL receive worker for endpoint '{EndpointName}' encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogReceiveWorkerError(ILogger logger, string endpointName, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = 4002,
        Level = LogLevel.Information,
        Message = "SQL receive worker for endpoint '{EndpointName}' recovered connectivity cleanly.")]
    private static partial void LogConnectivityRecovered(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = 2003,
        EventName = "DeliveryLeaseExpired",
        Level = LogLevel.Warning,
        Message = "Delivery '{DeliveryId}' on endpoint '{EndpointName}' exceeded its delivery lease ({LeaseTimeoutSeconds}s); rolling back SQL transaction for redelivery.")]
    private static partial void LogDeliveryLeaseExpired(ILogger logger, string endpointName, string deliveryId, int leaseTimeoutSeconds);

    private enum SettlementKind
    {
        Ack,
        Nack,
        Abandoned,
        LeaseExpired,
    }

    private sealed record DeliverySettlement(SettlementKind Kind, DeliveryAck? Ack = null, DeliveryNack? Nack = null);

    private sealed class PendingDelivery(DateTimeOffset leaseExpiresAt, DateTimeOffset maxLeaseExpiry)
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
                if (_tcs.Task.IsCompleted || utcNow >= maxLeaseExpiry)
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
                DateTimeOffset currentExpiry;
                lock (_leaseLock)
                {
                    currentExpiry = _leaseExpiresAt;
                }

                TimeSpan remaining = currentExpiry - timeProvider.GetUtcNow();
                if (remaining <= TimeSpan.Zero)
                {
                    return new DeliverySettlement(SettlementKind.LeaseExpired);
                }

                try
                {
                    return await _tcs.Task.WaitAsync(remaining, timeProvider, abortToken).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    lock (_leaseLock)
                    {
                        if (timeProvider.GetUtcNow() < _leaseExpiresAt)
                        {
                            continue;
                        }
                    }

                    return new DeliverySettlement(SettlementKind.LeaseExpired);
                }
                catch (OperationCanceledException)
                {
                    return new DeliverySettlement(SettlementKind.Abandoned);
                }
            }
        }
    }
}
