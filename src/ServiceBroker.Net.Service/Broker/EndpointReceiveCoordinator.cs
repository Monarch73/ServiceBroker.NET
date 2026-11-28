using System.Collections.Concurrent;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages credit-gated SQL <c>WAITFOR (RECEIVE)</c> loops bound to connected gRPC <c>ConsumeStream</c> sessions,
/// holding each SQL transaction open until explicit client <c>ACK</c>/<c>NACK</c>, disconnect, or lease expiry (<c>ADR-011</c>, <c>FR-046</c>).
/// </summary>
public sealed partial class EndpointReceiveCoordinator
{
    private readonly BrokerEngine _engine;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly IHostApplicationLifetime _hostLifetime;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<EndpointReceiveCoordinator> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointReceiveCoordinator"/> class.
    /// </summary>
    public EndpointReceiveCoordinator(
        BrokerEngine engine,
        ServiceBrokerSystemMessageHandler systemHandler,
        IHostApplicationLifetime hostLifetime,
        ILogger<EndpointReceiveCoordinator> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(hostLifetime);
        ArgumentNullException.ThrowIfNull(logger);

        _engine = engine;
        _systemHandler = systemHandler;
        _hostLifetime = hostLifetime;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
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

        int initialCredits = Math.Clamp(init.InitialCredits <= 0 ? 1 : init.InitialCredits, 1, 64);
        int batchSize = Math.Clamp(init.ReceiveBatchSize <= 0 ? 1 : init.ReceiveBatchSize, 1, SqlServiceBrokerTransport.MaxReceiveBatchSize);

        LogClientConnected(_logger, init.ClientInstanceId, endpoint.EndpointName, initialCredits);

        using var credits = new SemaphoreSlim(initialCredits, int.MaxValue);
        using var writeLock = new SemaphoreSlim(1, 1);
        using var stopAcceptingCts = CancellationTokenSource.CreateLinkedTokenSource(callCancellationToken, _hostLifetime.ApplicationStopping);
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
                while (await requestStream.MoveNext(callCancellationToken).ConfigureAwait(false))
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

        // Spawn credit-gated SQL WAITFOR (RECEIVE) worker loops
        Task[] workerTasks = Enumerable.Range(0, initialCredits)
            .Select(_ => RunReceiveWorkerLoopAsync(
                endpoint,
                batchSize,
                credits,
                writeLock,
                responseStream,
                pending,
                stopAcceptingCts.Token,
                abortCts.Token))
            .ToArray();

        try
        {
            // Wait for all workers to finish draining in-flight deliveries up to ShutdownTimeout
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
        int batchSize,
        SemaphoreSlim credits,
        SemaphoreSlim writeLock,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        ConcurrentDictionary<string, PendingDelivery> pending,
        CancellationToken stopAcceptingToken,
        CancellationToken abortToken)
    {
        int waitTimeoutMs = Math.Clamp((int)_engine.Options.ReceiveWaitTimeout.TotalMilliseconds, 500, 10_000);
        string schemaName = _engine.CurrentModel.SchemaName;

        while (!stopAcceptingToken.IsCancellationRequested)
        {
            bool creditAcquired = false;
            try
            {
                await credits.WaitAsync(stopAcceptingToken).ConfigureAwait(false);
                creditAcquired = true;
            }
            catch (OperationCanceledException)
            {
                break;
            }

            bool deliveredToClient = false;
            try
            {
                await using SqlConnection connection = await _engine.ConnectionFactory
                    .CreateOpenConnectionAsync(stopAcceptingToken)
                    .ConfigureAwait(false);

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
                        batchSize: batchSize,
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

                if (batch.Count == 0)
                {
                    await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
                    continue;
                }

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

                    deliveredToClient = true;
                    string deliveryId = Guid.CreateVersion7().ToString("N");
                    DateTimeOffset now = _timeProvider.GetUtcNow();
                    DateTimeOffset initialLeaseExpiry = now.Add(_engine.Options.DeliveryLeaseTimeout);
                    DateTimeOffset maxLeaseExpiry = now.Add(_engine.Options.MaxDeliveryLeaseDuration);

                    var delivery = new PendingDelivery(initialLeaseExpiry, maxLeaseExpiry);
                    pending[deliveryId] = delivery;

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
                                ExpectsResponse = false,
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
                                await _engine.SendOnTransactionAsync(
                                    connection,
                                    transaction,
                                    targetServiceUri,
                                    downstream.EnvelopeJsonUtf8.Memory,
                                    abortToken).ConfigureAwait(false);
                            }
                        }
                        else if (settlement.Kind == SettlementKind.Nack && settlement.Nack is not null)
                        {
                            if (settlement.Nack.Action == NackAction.Discard)
                            {
                                // Cleanly consume and discard (e.g., UnhandledMessagePolicy.Discard)
                            }
                            else
                            {
                                // Phase 9 adds full savepoint DLQ & DialogTimer routing; for now route raw/abandoned safely
                                shouldRollbackOuter = true;
                                break;
                            }
                        }
                        else
                        {
                            // Abandoned / client disconnected / lease expired -> rollback so SQL retains message (NFR-001)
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
                LogReceiveWorkerError(_logger, endpoint.EndpointName, ex);
                try
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(250), stopAcceptingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
            finally
            {
                // If we never delivered an app message (timeout or system message), return unused credit immediately
                if (creditAcquired && !deliveredToClient)
                {
                    credits.Release();
                }
            }
        }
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
        Message = "SQL receive worker for endpoint '{EndpointName}' encountered a transient error.")]
    private static partial void LogReceiveWorkerError(ILogger logger, string endpointName, Exception exception);

    private enum SettlementKind
    {
        Ack,
        Nack,
        Abandoned,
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
                    return new DeliverySettlement(SettlementKind.Abandoned);
                }

                try
                {
                    return await _tcs.Task.WaitAsync(remaining, timeProvider, abortToken).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    // Re-check whether a heartbeat extended _leaseExpiresAt while waiting
                    lock (_leaseLock)
                    {
                        if (timeProvider.GetUtcNow() < _leaseExpiresAt)
                        {
                            continue;
                        }
                    }

                    return new DeliverySettlement(SettlementKind.Abandoned);
                }
                catch (OperationCanceledException)
                {
                    return new DeliverySettlement(SettlementKind.Abandoned);
                }
            }
        }
    }
}
