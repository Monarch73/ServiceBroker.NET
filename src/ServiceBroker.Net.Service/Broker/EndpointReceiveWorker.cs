using System.Diagnostics;
using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Executes credit-gated SQL Server Service Broker <c>WAITFOR (RECEIVE TOP (@batchSize))</c> worker loops
/// for an endpoint, maintaining per-message savepoints and transient outage recovery.
/// </summary>
internal sealed partial class EndpointReceiveWorker
{
    private const string SavepointNamePrefix = "sb_msg_";
    private const string BatchPlanSavepointName = "sb_batch_plan";

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly PoisonMessageGuard _poisonGuard;
    private readonly MessageSettlementProcessor _settlementProcessor;
    private readonly ReceivePipelineState _pipelineState;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;

    public EndpointReceiveWorker(
        ITopologyStateProvider topologyStateProvider,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        IMessageSerializer serializer,
        ServiceBrokerSystemMessageHandler systemHandler,
        PoisonMessageGuard poisonGuard,
        MessageSettlementProcessor settlementProcessor,
        ReceivePipelineState pipelineState,
        ILogger<EndpointReceiveWorker>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(poisonGuard);
        ArgumentNullException.ThrowIfNull(settlementProcessor);
        ArgumentNullException.ThrowIfNull(pipelineState);

        _topologyStateProvider = topologyStateProvider;
        _transactionFactory = transactionFactory;
        _transport = transport;
        _options = options.Value;
        _serializer = serializer;
        _systemHandler = systemHandler;
        _poisonGuard = poisonGuard;
        _settlementProcessor = settlementProcessor;
        _pipelineState = pipelineState;
        _logger = logger ?? (ILogger)NullLogger<EndpointReceiveWorker>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task RunAsync(
        ReceiveWorkerContext workerContext,
        CancellationToken stopAcceptingToken,
        CancellationToken abortToken)
    {
        ArgumentNullException.ThrowIfNull(workerContext);

        if (!await TryAcquireGlobalSlotAsync(workerContext.Endpoint, stopAcceptingToken).ConfigureAwait(false))
        {
            return;
        }

        int waitTimeoutMs = Math.Clamp(
            (int)_options.ReceiveWaitTimeout.TotalMilliseconds,
            ServiceBrokerServiceDefaults.MinReceiveWaitTimeoutMs,
            ServiceBrokerServiceDefaults.MaxReceiveWaitTimeoutMs);
        string schemaName = _topologyStateProvider.CurrentModel.SchemaName;
        IBrokerConnectionSession? session = null;
        int outageAttempt = 0;

        try
        {
            while (!stopAcceptingToken.IsCancellationRequested)
            {
                int acquiredCredits = await AcquireCreditsAsync(
                    workerContext.CreditWindow,
                    workerContext.MaxBatchSize,
                    workerContext.AllowPipelinedBatchDelivery,
                    stopAcceptingToken).ConfigureAwait(false);
                if (acquiredCredits == 0)
                {
                    break;
                }

                // Ownership transfers monotonically: RunAsync -> ExecuteReceiveIterationAsync -> ProcessBatchAsync.
                bool creditsDelegatedToBatch = false;
                try
                {
                    IBrokerConnectionSession? previousSession = session;
                    session = null;
                    session = await EnsureOpenSessionAsync(previousSession, stopAcceptingToken).ConfigureAwait(false);

                    creditsDelegatedToBatch = true;
                    ReceiveIterationOutcome outcome = await ExecuteReceiveIterationAsync(
                        workerContext,
                        schemaName,
                        waitTimeoutMs,
                        acquiredCredits,
                        outageAttempt,
                        session,
                        stopAcceptingToken,
                        abortToken).ConfigureAwait(false);
                    outageAttempt = outcome.OutageAttempt;
                    if (outcome.ShouldBreak)
                    {
                        break;
                    }
                }
                catch (BrokerAuthorizationException)
                {
                    workerContext.SignalAuthFault();
                    BrokerPrincipal principal = workerContext.Session.Init.Principal ?? BrokerPrincipal.Anonymous;
                    LogConsumeStreamTerminatedForAuthz(
                        _logger,
                        workerContext.Endpoint.EndpointName,
                        principal.PrincipalId,
                        principal.AuthenticationScheme);
                    throw;
                }
                catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (stopAcceptingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))
                {
                    break;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    (session, outageAttempt, bool shouldBreak) = await HandleWorkerOutageAsync(
                        workerContext.Endpoint,
                        session,
                        outageAttempt,
                        ex,
                        stopAcceptingToken).ConfigureAwait(false);
                    if (shouldBreak)
                    {
                        break;
                    }
                }
                finally
                {
                    if (!creditsDelegatedToBatch)
                    {
                        workerContext.CreditWindow.ReturnUnused(acquiredCredits);
                    }
                }
            }
        }
        finally
        {
            if (session is not null)
            {
                await session.DisposeAsync().ConfigureAwait(false);
            }

            _pipelineState.DecrementActiveSqlWorker(workerContext.Endpoint.EndpointName, workerContext.Endpoint.IsTemporary);
            _pipelineState.ReleaseGlobalWorkerSlot();
        }
    }

    internal static int ParseRedeliveryAttempt(MessageEnvelope? envelope)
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

    private static async Task<int> AcquireCreditsAsync(
        CreditWindow creditWindow,
        int maxBatchSize,
        bool atomicBatchAcquire,
        CancellationToken cancellationToken)
    {
        if (atomicBatchAcquire)
        {
            try
            {
                return await creditWindow.AcquireUpToAsync(maxBatchSize, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return 0;
            }
        }

        try
        {
            await creditWindow.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return 0;
        }

        int acquiredCredits = 1;

        // Greedily acquire up to maxBatchSize credits without blocking so RECEIVE TOP (@N) never exceeds client credit window
        while (acquiredCredits < maxBatchSize && creditWindow.TryWaitZero())
        {
            acquiredCredits++;
        }

        return acquiredCredits;
    }

    private static bool IsEndDialogOrError(string messageTypeName) =>
        string.Equals(messageTypeName, ServiceBrokerSystemMessageTypes.EndDialog, StringComparison.Ordinal)
        || string.Equals(messageTypeName, ServiceBrokerSystemMessageTypes.Error, StringComparison.Ordinal);

    private static void RecordApplicationMessageReceived(
        EndpointTopologyModel endpoint,
        MessageEnvelope? parsedEnvelope)
    {
        ServiceBrokerMetrics.RecordMessageReceived(endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Service);
        if (parsedEnvelope?.Headers.TryGetValue(ServiceBrokerHeaders.Source, out string? src) == true
            && string.Equals(src, ServiceBrokerHeaders.Sources.TSql, StringComparison.OrdinalIgnoreCase))
        {
            ServiceBrokerMetrics.RecordTSqlMessageReceived(endpoint.MetricEndpointName);
        }
    }

    private static bool ExpectsResponse(MessageEnvelope? parsedEnvelope) =>
        parsedEnvelope is not null
        && (!string.IsNullOrWhiteSpace(parsedEnvelope.ResponseService)
            || (parsedEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                && string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Request, StringComparison.OrdinalIgnoreCase)));

    private static DeliveredBrokerMessage CreateOutboundDelivery(
        string deliveryId,
        ReceivedBrokerMessage message,
        int redeliveryAttempt,
        DateTimeOffset initialLeaseExpiry,
        bool expectsResponse) =>
        new(
            DeliveryId: deliveryId,
            ConversationHandle: message.ConversationHandle,
            ConversationGroupId: message.ConversationGroupId,
            MessageSequenceNumber: message.MessageSequenceNumber,
            EnvelopeJsonUtf8: message.MessageBody,
            ServiceName: message.ServiceName,
            ContractName: message.ContractName,
            RedeliveryAttempt: redeliveryAttempt,
            LeaseExpiresAt: initialLeaseExpiry,
            ExpectsResponse: expectsResponse);

    private async Task<bool> TryAcquireGlobalSlotAsync(EndpointTopologyModel endpoint, CancellationToken stopAcceptingToken)
    {
        try
        {
            await _pipelineState.WaitForGlobalWorkerSlotAsync(stopAcceptingToken).ConfigureAwait(false);
            _pipelineState.IncrementActiveSqlWorker(endpoint.EndpointName, endpoint.IsTemporary);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    private async Task<IBrokerConnectionSession> EnsureOpenSessionAsync(
        IBrokerConnectionSession? session,
        CancellationToken stopAcceptingToken)
    {
        if (session is not null && !session.IsOpen)
        {
            await session.DisposeAsync().ConfigureAwait(false);
            session = null;
        }

        return session ?? await _transactionFactory
            .OpenSessionAsync(ensureXactAbortOff: true, stopAcceptingToken)
            .ConfigureAwait(false);
    }

    private async Task<ReceiveIterationOutcome> ExecuteReceiveIterationAsync(
        ReceiveWorkerContext workerContext,
        string schemaName,
        int waitTimeoutMs,
        int acquiredCredits,
        int outageAttempt,
        IBrokerConnectionSession session,
        CancellationToken stopAcceptingToken,
        CancellationToken abortToken)
    {
        bool creditsDelegatedToBatch = false;
        try
        {
            await using IBrokerTransactionContext transaction = await session
                .BeginTransactionAsync(stopAcceptingToken)
                .ConfigureAwait(false);

            IReadOnlyList<ReceivedBrokerMessage>? batch = await TryReceiveBatchAsync(
                transaction,
                schemaName,
                workerContext.Endpoint.QueueName,
                acquiredCredits,
                waitTimeoutMs,
                stopAcceptingToken).ConfigureAwait(false);
            if (batch is null)
            {
                return new ReceiveIterationOutcome(ShouldBreak: true, outageAttempt);
            }

            _pipelineState.ClearQueueDisabledState(workerContext.Endpoint.EndpointName);

            if (batch.Count == 0)
            {
                await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
                if (outageAttempt > 0)
                {
                    outageAttempt = 0;
                    LogConnectivityRecovered(_logger, workerContext.Endpoint.EndpointName);
                }

                return new ReceiveIterationOutcome(ShouldBreak: false, outageAttempt);
            }

            creditsDelegatedToBatch = true;
            await ProcessBatchAsync(
                workerContext,
                transaction,
                batch,
                acquiredCredits,
                abortToken).ConfigureAwait(false);
            if (outageAttempt > 0)
            {
                outageAttempt = 0;
                LogConnectivityRecovered(_logger, workerContext.Endpoint.EndpointName);
            }

            return new ReceiveIterationOutcome(ShouldBreak: false, outageAttempt);
        }
        finally
        {
            if (!creditsDelegatedToBatch)
            {
                workerContext.CreditWindow.ReturnUnused(acquiredCredits);
            }
        }
    }

    private async Task<IReadOnlyList<ReceivedBrokerMessage>?> TryReceiveBatchAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string queueName,
        int batchSize,
        int waitTimeoutMs,
        CancellationToken stopAcceptingToken)
    {
        try
        {
            _pipelineState.IncrementSqlReceiveRoundTrip();
            return await _transport.ReceiveBatchAsync(
                transaction,
                schemaName,
                queueName,
                batchSize: batchSize,
                waitTimeoutMs: waitTimeoutMs,
                cancellationToken: stopAcceptingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
        {
            await transaction.SafeRollbackAsync().ConfigureAwait(false);
            return null;
        }
        catch (Exception ex) when (stopAcceptingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))
        {
            await transaction.SafeRollbackAsync().ConfigureAwait(false);
            return null;
        }
    }

    private async Task ProcessBatchAsync(
        ReceiveWorkerContext workerContext,
        IBrokerTransactionContext transaction,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        int acquiredCredits,
        CancellationToken abortToken)
    {
        if (workerContext.AllowPipelinedBatchDelivery)
        {
            await ProcessPipelinedBatchAsync(
                workerContext,
                transaction,
                batch,
                acquiredCredits,
                abortToken).ConfigureAwait(false);
            return;
        }

        int deliveredAppMessages = 0;
        try
        {
            ServiceBrokerMetrics.RecordSqlReceiveBatchSize(workerContext.Endpoint.MetricEndpointName, batch.Count);

            bool countedAppBatch = false;
            bool shouldRollbackOuter = false;
            int poisonThreshold = _pipelineState.GetPoisonRollbackThreshold(workerContext.Endpoint.EndpointName);
            var committedMessageKeys = new List<(Guid Handle, long Seq)>(batch.Count);
            var batchAppMessages = new List<ReceivedBrokerMessage>(batch.Count);
            var endedHandles = new HashSet<Guid>();
            var batchPlan = new BatchSettlementPlan();
            int appMessageIndex = 0;

            foreach (ReceivedBrokerMessage message in batch)
            {
                if (await TryHandleSystemMessageAsync(transaction, message, endedHandles, abortToken).ConfigureAwait(false))
                {
                    continue;
                }

                if (!countedAppBatch)
                {
                    _pipelineState.IncrementReceiveBatchCount(workerContext.Endpoint.EndpointName);
                    countedAppBatch = true;
                }

                MessageEnvelope? parsedEnvelope = EnvelopeRoutingKeyReconciler.TryPeekEnvelope(_serializer, message.MessageBody);
                int redeliveryAttempt = ParseRedeliveryAttempt(parsedEnvelope);

                if (TryPreparePoisonQuarantine(
                        workerContext,
                        message,
                        parsedEnvelope,
                        poisonThreshold,
                        redeliveryAttempt,
                        batchPlan))
                {
                    batchAppMessages.Add(message);
                    committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                    continue;
                }

                // Establish per-message savepoint sb_msg_i strictly before MarkDelivered so NACK routing commits with 0 SQL rollbacks (SPEC-07 §4)
                string savepointName = string.Create(CultureInfo.InvariantCulture, $"{SavepointNamePrefix}{appMessageIndex++}");
                await transaction.SavepointAsync(savepointName, abortToken).ConfigureAwait(false);

                deliveredAppMessages++;
                workerContext.CreditWindow.MarkDelivered();
                batchAppMessages.Add(message);

                SettlementOutcome outcome = await ProcessApplicationMessageAsync(
                    workerContext,
                    transaction,
                    message,
                    parsedEnvelope,
                    redeliveryAttempt,
                    savepointName,
                    batchPlan,
                    abortToken).ConfigureAwait(false);

                if (outcome.CommitMessage)
                {
                    committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                }

                if (outcome.RollbackOuterTransaction)
                {
                    shouldRollbackOuter = true;
                    break;
                }
            }

            if (shouldRollbackOuter)
            {
                await transaction.SafeRollbackAsync().ConfigureAwait(false);
            }
            else
            {
                await ExecuteBatchPlanAndCommitAsync(
                    workerContext.Endpoint,
                    transaction,
                    batchPlan,
                    endedHandles,
                    committedMessageKeys,
                    batchAppMessages,
                    abortToken).ConfigureAwait(false);
            }
        }
        finally
        {
            // Return any unused credits (e.g., empty WAITFOR timeout, system messages, or partial batch)
            int unusedCredits = acquiredCredits - deliveredAppMessages;
            if (unusedCredits > 0)
            {
                workerContext.CreditWindow.ReturnUnused(unusedCredits);
            }
        }
    }

    private async Task ProcessPipelinedBatchAsync(
        ReceiveWorkerContext workerContext,
        IBrokerTransactionContext transaction,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        int acquiredCredits,
        CancellationToken abortToken)
    {
        var progress = new PipelinedBatchProgress(batch.Count);
        bool unusedCreditsReturned = false;

        try
        {
            ServiceBrokerMetrics.RecordSqlReceiveBatchSize(workerContext.Endpoint.MetricEndpointName, batch.Count);

            var committedMessageKeys = new List<(Guid Handle, long Seq)>(batch.Count);
            var batchAppMessages = new List<ReceivedBrokerMessage>(batch.Count);
            var endedHandles = new HashSet<Guid>();
            var batchPlan = new BatchSettlementPlan();

            await PipelineOutboundDeliveriesAsync(
                workerContext,
                transaction,
                batch,
                progress,
                committedMessageKeys,
                batchAppMessages,
                endedHandles,
                batchPlan,
                abortToken).ConfigureAwait(false);

            // Immediately return unused credits once the send pipeline finishes so sibling workers pull right away.
            int unusedCredits = acquiredCredits - progress.DeliveredAppMessages;
            if (unusedCredits > 0)
            {
                workerContext.CreditWindow.ReturnUnused(unusedCredits);
            }

            unusedCreditsReturned = true;

            bool shouldRollbackOuter = await SettlePipelinedDeliveriesAsync(
                workerContext,
                transaction,
                progress,
                committedMessageKeys,
                batchPlan,
                abortToken).ConfigureAwait(false);

            if (shouldRollbackOuter)
            {
                await transaction.SafeRollbackAsync().ConfigureAwait(false);
            }
            else
            {
                await ExecuteBatchPlanAndCommitAsync(
                    workerContext.Endpoint,
                    transaction,
                    batchPlan,
                    endedHandles,
                    committedMessageKeys,
                    batchAppMessages,
                    abortToken).ConfigureAwait(false);
            }
        }
        finally
        {
            for (int i = progress.NextSettlementIndex; i < progress.PendingItems.Count; i++)
            {
                PipelinedPendingItem remaining = progress.PendingItems[i];
                workerContext.Pending.TryRemove(remaining.DeliveryId, out _);
                remaining.Delivery.TrySetAbandoned();
                remaining.ReceiveActivity?.Dispose();
                workerContext.CreditWindow.TryReclaimOne();
            }

            if (!unusedCreditsReturned)
            {
                int unusedCredits = acquiredCredits - progress.DeliveredAppMessages;
                if (unusedCredits > 0)
                {
                    workerContext.CreditWindow.ReturnUnused(unusedCredits);
                }
            }
        }
    }

    private async Task PipelineOutboundDeliveriesAsync(
        ReceiveWorkerContext workerContext,
        IBrokerTransactionContext transaction,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        PipelinedBatchProgress progress,
        List<(Guid Handle, long Seq)> committedMessageKeys,
        List<ReceivedBrokerMessage> batchAppMessages,
        HashSet<Guid> endedHandles,
        BatchSettlementPlan batchPlan,
        CancellationToken abortToken)
    {
        EndpointTopologyModel endpoint = workerContext.Endpoint;
        bool countedAppBatch = false;
        int poisonThreshold = _pipelineState.GetPoisonRollbackThreshold(endpoint.EndpointName);

        foreach (ReceivedBrokerMessage message in batch)
        {
            if (await TryHandleSystemMessageAsync(transaction, message, endedHandles, abortToken).ConfigureAwait(false))
            {
                continue;
            }

            if (!countedAppBatch)
            {
                _pipelineState.IncrementReceiveBatchCount(endpoint.EndpointName);
                countedAppBatch = true;
            }

            MessageEnvelope? parsedEnvelope = EnvelopeRoutingKeyReconciler.TryPeekEnvelope(_serializer, message.MessageBody);
            int redeliveryAttempt = ParseRedeliveryAttempt(parsedEnvelope);

            if (TryPreparePoisonQuarantine(
                    workerContext,
                    message,
                    parsedEnvelope,
                    poisonThreshold,
                    redeliveryAttempt,
                    batchPlan))
            {
                batchAppMessages.Add(message);
                committedMessageKeys.Add((message.ConversationHandle, message.MessageSequenceNumber));
                continue;
            }

            RecordApplicationMessageReceived(endpoint, parsedEnvelope);
            Activity? receiveActivity = ServiceBrokerDiagnostics.StartServiceReceiveActivity(
                endpoint.EndpointName,
                parsedEnvelope,
                message.ConversationHandle,
                message.MessageBody.Length);

            string deliveryId = Guid.CreateVersion7().ToString("N");
            DateTimeOffset now = _timeProvider.GetUtcNow();
            DateTimeOffset initialLeaseExpiry = now.Add(_options.DeliveryLeaseTimeout);
            DateTimeOffset maxLeaseExpiry = now.Add(_options.MaxDeliveryLeaseDuration);
            var delivery = new PendingDelivery(initialLeaseExpiry, maxLeaseExpiry);
            bool expectsResponse = ExpectsResponse(parsedEnvelope);

            workerContext.Pending[deliveryId] = delivery;
            progress.DeliveredAppMessages++;
            workerContext.CreditWindow.MarkDelivered();
            batchAppMessages.Add(message);

            DeliveredBrokerMessage outboundDelivery = CreateOutboundDelivery(
                deliveryId,
                message,
                redeliveryAttempt,
                initialLeaseExpiry,
                expectsResponse);

            long deliveryStartedTimestamp = _timeProvider.GetTimestamp();
            try
            {
                await workerContext.Session.SendDeliveryAsync(outboundDelivery, abortToken).ConfigureAwait(false);
            }
            catch
            {
                workerContext.Pending.TryRemove(deliveryId, out _);
                delivery.TrySetAbandoned();
                receiveActivity?.Dispose();
                workerContext.CreditWindow.TryReclaimOne();
                throw;
            }

            progress.PendingItems.Add(new PipelinedPendingItem(
                deliveryId,
                message,
                parsedEnvelope,
                redeliveryAttempt,
                expectsResponse,
                delivery,
                deliveryStartedTimestamp,
                receiveActivity));
        }
    }

    private async Task<bool> SettlePipelinedDeliveriesAsync(
        ReceiveWorkerContext workerContext,
        IBrokerTransactionContext transaction,
        PipelinedBatchProgress progress,
        List<(Guid Handle, long Seq)> committedMessageKeys,
        BatchSettlementPlan batchPlan,
        CancellationToken abortToken)
    {
        EndpointTopologyModel endpoint = workerContext.Endpoint;
        BrokerPrincipal principal = workerContext.Session.Init.Principal ?? BrokerPrincipal.Anonymous;

        for (int i = 0; i < progress.PendingItems.Count; i++)
        {
            progress.NextSettlementIndex = i;
            PipelinedPendingItem item = progress.PendingItems[i];
            bool shouldReclaimItemCredit = true;
            try
            {
                DeliverySettlement settlement = await item.Delivery
                    .WaitForSettlementAsync(_timeProvider, abortToken)
                    .ConfigureAwait(false);

                LogIfSlowConsumer(endpoint, item.DeliveryId, settlement, item.DeliveryStartedTimestamp);

                string savepointName = string.Create(CultureInfo.InvariantCulture, $"{SavepointNamePrefix}{i}");
                await transaction.SavepointAsync(savepointName, abortToken).ConfigureAwait(false);

                Task<SettlementOutcome> settlementTask = _settlementProcessor.PrepareSettlementAsync(
                    endpoint,
                    transaction,
                    item.Message,
                    item.ParsedEnvelope,
                    item.RedeliveryAttempt,
                    savepointName,
                    item.DeliveryId,
                    item.ExpectsResponse,
                    settlement,
                    workerContext.CreditWindow,
                    batchPlan,
                    abortToken,
                    principal: principal,
                    suppressPoisonRecording: workerContext.IsAuthFaulted);

                // MessageSettlementProcessor.ProcessExpiredOrAbandoned synchronously reclaims one credit
                // for LeaseExpired and Abandoned settlements.
                bool settlementReclaimedCredit = settlement.Kind is not (SettlementKind.Ack or SettlementKind.Nack);
                SettlementOutcome outcome = await settlementTask.ConfigureAwait(false);

                shouldReclaimItemCredit = outcome.RollbackOuterTransaction && !settlementReclaimedCredit;

                if (outcome.CommitMessage)
                {
                    committedMessageKeys.Add((item.Message.ConversationHandle, item.Message.MessageSequenceNumber));
                }

                if (outcome.RollbackOuterTransaction)
                {
                    return true;
                }
            }
            catch (Exception ex) when (SqlTransientErrorDetector.TryGetSqlErrorNumber(ex, out _))
            {
                RecordPoisonFailure(item.Message, ex);
                throw;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException and not BrokerAuthorizationException)
            {
                RecordPoisonFailure(item.Message, ex);
                throw;
            }
            finally
            {
                if (shouldReclaimItemCredit)
                {
                    workerContext.CreditWindow.TryReclaimOne();
                }

                workerContext.Pending.TryRemove(item.DeliveryId, out _);
                item.ReceiveActivity?.Dispose();
                progress.NextSettlementIndex = i + 1;
            }
        }

        return false;
    }

    private void RecordPoisonFailure(ReceivedBrokerMessage message, Exception ex)
    {
        if (SqlTransientErrorDetector.TryGetSqlErrorNumber(ex, out int sqlErrorNumber))
        {
            _poisonGuard.RecordFailure(
                message.ConversationHandle,
                message.MessageSequenceNumber,
                isDeadlock: SqlTransientErrorDetector.IsDeadlock(ex),
                $"SQL error {sqlErrorNumber}: {ex.Message}");
            return;
        }

        _poisonGuard.RecordFailure(
            message.ConversationHandle,
            message.MessageSequenceNumber,
            isDeadlock: false,
            $"{ex.GetType().Name}: {ex.Message}");
    }

    private async Task<bool> TryHandleSystemMessageAsync(
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        HashSet<Guid> endedHandles,
        CancellationToken abortToken)
    {
        if (IsEndDialogOrError(message.MessageTypeName) && endedHandles.Contains(message.ConversationHandle))
        {
            return true;
        }

        if (!await _systemHandler.TryHandleAsync(transaction, message, cancellationToken: abortToken).ConfigureAwait(false))
        {
            return false;
        }

        if (IsEndDialogOrError(message.MessageTypeName))
        {
            endedHandles.Add(message.ConversationHandle);
        }

        return true;
    }

    private bool TryPreparePoisonQuarantine(
        ReceiveWorkerContext workerContext,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int poisonThreshold,
        int redeliveryAttempt,
        BatchSettlementPlan batchPlan)
    {
        // Tier 3: Pre-dispatch PoisonMessageGuard check (quarantines at threshold 3 < 5 before SQL disables queue; FR-039)
        if (!_poisonGuard.ShouldQuarantine(
                message.ConversationHandle,
                message.MessageSequenceNumber,
                poisonThreshold,
                out int rollbackCount,
                out string? poisonReason))
        {
            return false;
        }

        _settlementProcessor.PreparePoisonQuarantine(
            workerContext.Endpoint,
            message,
            parsedEnvelope,
            rollbackCount,
            poisonReason,
            redeliveryAttempt,
            batchPlan);
        return true;
    }

    private async Task ExecuteBatchPlanAndCommitAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        BatchSettlementPlan batchPlan,
        ISet<Guid> endedHandles,
        List<(Guid Handle, long Seq)> committedMessageKeys,
        List<ReceivedBrokerMessage> batchAppMessages,
        CancellationToken abortToken)
    {
        EndpointDeadlockRecoveryGate deadlockGate = _pipelineState.GetDeadlockRecoveryGate(endpoint.EndpointName);
        bool enteredSingleFlight = false;
        if (deadlockGate.IsRecovering)
        {
            await deadlockGate.WaitSingleFlightAsync(abortToken).ConfigureAwait(false);
            enteredSingleFlight = true;
        }

        try
        {
            bool useSavepoint = batchPlan.HasOperations;
            HashSet<(Guid Handle, long Seq)>? quarantinedOwners = null;

            while (true)
            {
                if (useSavepoint)
                {
                    await transaction.SavepointAsync(BatchPlanSavepointName, abortToken).ConfigureAwait(false);
                }

                var attemptEndedHandles = new HashSet<Guid>(endedHandles);
                try
                {
                    await _settlementProcessor
                        .ExecuteBatchPlanAsync(transaction, batchPlan, attemptEndedHandles, abortToken)
                        .ConfigureAwait(false);
                    break;
                }
                catch (Exception ex) when (
                    ex is MessageTooLargeException or EndpointNotFoundException
                    && useSavepoint
                    && batchPlan.FailingOwnerMessage is { } failingOwner)
                {
                    var ownerKey = (failingOwner.ConversationHandle, failingOwner.MessageSequenceNumber);
                    quarantinedOwners ??= new HashSet<(Guid Handle, long Seq)>();

                    if (!quarantinedOwners.Add(ownerKey) || !batchPlan.TryRemoveOwnerOperations(failingOwner))
                    {
                        throw;
                    }

                    bool rolledBack = await transaction
                        .TryRollbackToSavepointAsync(BatchPlanSavepointName, abortToken)
                        .ConfigureAwait(false);
                    if (!rolledBack)
                    {
                        throw;
                    }

                    batchPlan.FailingOwnerMessage = null;
                    string poisonReason = $"{ex.GetType().Name}: {ex.Message}";
                    QuarantineMessageForPlan(endpoint, failingOwner, poisonReason, batchPlan);

                    if (ex is EndpointNotFoundException { TargetServiceUri: { Length: > 0 } missingUri })
                    {
                        List<ReceivedBrokerMessage> siblingOwners = batchPlan.FindOwnersWithPlannedSendTo(missingUri);
                        for (int i = 0; i < siblingOwners.Count; i++)
                        {
                            ReceivedBrokerMessage sibling = siblingOwners[i];
                            var siblingKey = (sibling.ConversationHandle, sibling.MessageSequenceNumber);
                            if (!quarantinedOwners.Add(siblingKey))
                            {
                                continue;
                            }

                            if (!batchPlan.TryRemoveOwnerOperations(sibling))
                            {
                                continue;
                            }

                            QuarantineMessageForPlan(endpoint, sibling, poisonReason, batchPlan);
                        }
                    }
                }
            }

            await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            foreach ((Guid handle, long seq) in committedMessageKeys)
            {
                _poisonGuard.Clear(handle, seq);
            }

            if (committedMessageKeys.Count > 0)
            {
                deadlockGate.NotifyCommitSucceeded();
            }
        }
        catch (Exception ex) when (
            SqlTransientErrorDetector.TryGetSqlErrorNumber(ex, out _)
            || (ex is not OutOfMemoryException and not OperationCanceledException and not BrokerAuthorizationException))
        {
            if (batchPlan.FailingOwnerMessage is { } failingMessage)
            {
                RecordPoisonFailure(failingMessage, ex);
            }
            else
            {
                for (int i = 0; i < batchAppMessages.Count; i++)
                {
                    RecordPoisonFailure(batchAppMessages[i], ex);
                }
            }

            if (SqlTransientErrorDetector.IsDeadlock(ex))
            {
                int consecutive = deadlockGate.NotifyDeadlock();
                await transaction.SafeRollbackAsync().ConfigureAwait(false);

                if (enteredSingleFlight)
                {
                    TimeSpan cooldown = ComputeDeadlockBackoffDelay(consecutive - 1);
                    try
                    {
                        await Task.Delay(cooldown, _timeProvider, abortToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        // Stream or host is aborting.
                    }
                }
            }

            throw;
        }
        finally
        {
            if (enteredSingleFlight)
            {
                deadlockGate.ReleaseSingleFlight();
            }
        }
    }

    private void QuarantineMessageForPlan(
        EndpointTopologyModel endpoint,
        ReceivedBrokerMessage message,
        string poisonReason,
        BatchSettlementPlan batchPlan)
    {
        MessageEnvelope? parsedEnvelope = EnvelopeRoutingKeyReconciler.TryPeekEnvelope(_serializer, message.MessageBody);
        int redeliveryAttempt = ParseRedeliveryAttempt(parsedEnvelope);
        _settlementProcessor.PreparePoisonQuarantine(
            endpoint,
            message,
            parsedEnvelope,
            rollbackCount: 1,
            poisonReason,
            redeliveryAttempt,
            batchPlan);
    }

    private TimeSpan ComputeDeadlockBackoffDelay(int attempt)
    {
        TimeSpan baseDelay = SqlTransientErrorDetector.ComputeBackoffDelay(
            attempt,
            _options.SqlReconnectMinDelay,
            _options.SqlReconnectMaxDelay,
            isDeadlock: true);
        if (attempt <= 0)
        {
            return baseDelay;
        }

        int multiplier = 1 << Math.Min(attempt, 3);
        TimeSpan scaled = TimeSpan.FromTicks(baseDelay.Ticks * multiplier);
        TimeSpan cap = baseDelay > _options.SqlReconnectMaxDelay ? baseDelay : _options.SqlReconnectMaxDelay;
        return scaled > cap ? cap : scaled;
    }

    private async Task<SettlementOutcome> ProcessApplicationMessageAsync(
        ReceiveWorkerContext workerContext,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int redeliveryAttempt,
        string savepointName,
        BatchSettlementPlan batchPlan,
        CancellationToken abortToken)
    {
        EndpointTopologyModel endpoint = workerContext.Endpoint;
        RecordApplicationMessageReceived(endpoint, parsedEnvelope);
        using Activity? receiveActivity = ServiceBrokerDiagnostics.StartServiceReceiveActivity(
            endpoint.EndpointName,
            parsedEnvelope,
            message.ConversationHandle,
            message.MessageBody.Length);

        string deliveryId = Guid.CreateVersion7().ToString("N");
        DateTimeOffset now = _timeProvider.GetUtcNow();
        DateTimeOffset initialLeaseExpiry = now.Add(_options.DeliveryLeaseTimeout);
        DateTimeOffset maxLeaseExpiry = now.Add(_options.MaxDeliveryLeaseDuration);

        var delivery = new PendingDelivery(initialLeaseExpiry, maxLeaseExpiry);
        workerContext.Pending[deliveryId] = delivery;

        bool expectsResponse = ExpectsResponse(parsedEnvelope);

        bool deliverySent = false;
        try
        {
            DeliveredBrokerMessage outboundDelivery = CreateOutboundDelivery(
                deliveryId,
                message,
                redeliveryAttempt,
                initialLeaseExpiry,
                expectsResponse);

            long deliveryStartedTimestamp = _timeProvider.GetTimestamp();
            try
            {
                await workerContext.Session.SendDeliveryAsync(outboundDelivery, abortToken).ConfigureAwait(false);
                deliverySent = true;
            }
            catch
            {
                workerContext.CreditWindow.TryReclaimOne();
                throw;
            }

            DeliverySettlement settlement = await delivery
                .WaitForSettlementAsync(_timeProvider, abortToken)
                .ConfigureAwait(false);

            LogIfSlowConsumer(endpoint, deliveryId, settlement, deliveryStartedTimestamp);

            return await _settlementProcessor.PrepareSettlementAsync(
                endpoint,
                transaction,
                message,
                parsedEnvelope,
                redeliveryAttempt,
                savepointName,
                deliveryId,
                expectsResponse,
                settlement,
                workerContext.CreditWindow,
                batchPlan,
                abortToken,
                principal: workerContext.Session.Init.Principal ?? BrokerPrincipal.Anonymous,
                suppressPoisonRecording: workerContext.IsAuthFaulted).ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.TryGetSqlErrorNumber(ex, out _))
        {
            RecordPoisonFailure(message, ex);
            throw;
        }
        catch (Exception ex) when (deliverySent && ex is not OutOfMemoryException and not OperationCanceledException and not BrokerAuthorizationException)
        {
            RecordPoisonFailure(message, ex);
            throw;
        }
        finally
        {
            workerContext.Pending.TryRemove(deliveryId, out _);
        }
    }

    private void LogIfSlowConsumer(
        EndpointTopologyModel endpoint,
        string deliveryId,
        DeliverySettlement settlement,
        long deliveryStartedTimestamp)
    {
        TimeSpan slowThreshold = _options.SlowConsumerWarningThreshold;
        if (slowThreshold <= TimeSpan.Zero
            || (settlement.Kind != SettlementKind.Ack && settlement.Kind != SettlementKind.Nack))
        {
            return;
        }

        TimeSpan elapsed = _timeProvider.GetElapsedTime(deliveryStartedTimestamp);
        if (elapsed >= slowThreshold)
        {
            LogSlowConsumerDetected(
                _logger,
                endpoint.EndpointName,
                deliveryId,
                (long)elapsed.TotalMilliseconds,
                (long)slowThreshold.TotalMilliseconds);
        }
    }

    private async Task<(IBrokerConnectionSession? Session, int OutageAttempt, bool ShouldBreak)> HandleWorkerOutageAsync(
        EndpointTopologyModel endpoint,
        IBrokerConnectionSession? session,
        int outageAttempt,
        Exception ex,
        CancellationToken stopAcceptingToken)
    {
        bool isQueueDisabled = SqlTransientErrorDetector.IsQueueDisabled(ex);
        bool isDeadlock = SqlTransientErrorDetector.IsDeadlock(ex);

        if (isQueueDisabled)
        {
            _pipelineState.MarkQueueDisabled(endpoint.EndpointName, _timeProvider.GetUtcNow());
            ServiceBrokerMetrics.RecordQueueDisabled(endpoint.MetricEndpointName);
            LogQueueDisabledDetected(_logger, endpoint.EndpointName, endpoint.QueueName);
        }

        if (isDeadlock)
        {
            _pipelineState.GetDeadlockRecoveryGate(endpoint.EndpointName).EnsureRecovering();
        }

        if (session is not null)
        {
            session.ClearPoolOnTransientError(ex);
            await session.DisposeAsync().ConfigureAwait(false);
            session = null;
        }

        TimeSpan delay = isDeadlock
            ? ComputeDeadlockBackoffDelay(outageAttempt)
            : SqlTransientErrorDetector.ComputeBackoffDelay(
                outageAttempt,
                _options.SqlReconnectMinDelay,
                _options.SqlReconnectMaxDelay,
                isDeadlock: false);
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
            return (session, outageAttempt, true);
        }

        return (session, outageAttempt, false);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReceiveWorkerTransientOutage,
        EventName = "TransientOutageDetected",
        Level = LogLevel.Warning,
        Message = "SQL receive worker for endpoint '{EndpointName}' encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogReceiveWorkerError(ILogger logger, string endpointName, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReceiveWorkerConnectivityRecovered,
        EventName = "ConnectivityRecovered",
        Level = LogLevel.Information,
        Message = "SQL receive worker for endpoint '{EndpointName}' recovered connectivity cleanly.")]
    private static partial void LogConnectivityRecovered(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.SlowConsumerDetected,
        EventName = "SlowConsumerDetected",
        Level = LogLevel.Warning,
        Message = "Consumer for endpoint '{EndpointName}' took {ElapsedMs} ms to settle delivery '{DeliveryId}' (threshold: {ThresholdMs} ms).")]
    private static partial void LogSlowConsumerDetected(ILogger logger, string endpointName, string deliveryId, long elapsedMs, long thresholdMs);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.QueueDisabledDetected,
        EventName = "QueueDisabledDetected",
        Level = LogLevel.Critical,
        Message = "Service Broker queue '{QueueName}' for endpoint '{EndpointName}' is disabled (SQL error 9617 / is_receive_enabled = 0). Inspect poison messages and re-enable via ALTER QUEUE WITH STATUS = ON.")]
    private static partial void LogQueueDisabledDetected(ILogger logger, string endpointName, string queueName);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcConsumeStreamTerminatedForAuthz,
        EventName = "GrpcConsumeStreamTerminatedForAuthz",
        Level = LogLevel.Warning,
        Message = "Terminating gRPC ConsumeStream on endpoint '{EndpointName}' for principal '{PrincipalId}' (scheme '{AuthenticationScheme}') after downstream authorization denial during DeliveryAck.")]
    private static partial void LogConsumeStreamTerminatedForAuthz(
        ILogger logger,
        string endpointName,
        string principalId,
        string authenticationScheme);

    private readonly record struct ReceiveIterationOutcome(
        bool ShouldBreak,
        int OutageAttempt);

    private sealed class PipelinedBatchProgress(int capacity)
    {
        public List<PipelinedPendingItem> PendingItems { get; } = new(capacity);
        public int DeliveredAppMessages { get; set; }
        public int NextSettlementIndex { get; set; }
    }

    private readonly record struct PipelinedPendingItem(
        string DeliveryId,
        ReceivedBrokerMessage Message,
        MessageEnvelope? ParsedEnvelope,
        int RedeliveryAttempt,
        bool ExpectsResponse,
        PendingDelivery Delivery,
        long DeliveryStartedTimestamp,
        Activity? ReceiveActivity);
}
