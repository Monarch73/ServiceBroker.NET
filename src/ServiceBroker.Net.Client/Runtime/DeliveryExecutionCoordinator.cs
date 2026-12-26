using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Coordinates per-delivery lease tracking, optional heartbeating, message dispatch, settlement transmission,
/// downstream metrics, and flow-control credit replenishment for both single and batch consumer executions.
/// </summary>
internal sealed partial class DeliveryExecutionCoordinator
{
    private readonly MessageDispatcher _dispatcher;
    private readonly DeliveryLeaseHeartbeater _heartbeater;
    private readonly TimeSpan _deliveryLeaseHeartbeatInterval;
    private readonly ILogger _logger;
    private readonly EndpointResilienceRegistry? _resilienceRegistry;

    public DeliveryExecutionCoordinator(
        MessageDispatcher dispatcher,
        DeliveryLeaseHeartbeater heartbeater,
        TimeSpan deliveryLeaseHeartbeatInterval,
        ILogger logger,
        EndpointResilienceRegistry? resilienceRegistry = null)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(heartbeater);
        ArgumentNullException.ThrowIfNull(logger);

        _dispatcher = dispatcher;
        _heartbeater = heartbeater;
        _deliveryLeaseHeartbeatInterval = deliveryLeaseHeartbeatInterval;
        _logger = logger;
        _resilienceRegistry = resilienceRegistry;
    }

    public async Task ExecuteDeliveryAsync(
        ClientEndpointRegistration endpoint,
        IBrokerConsumeStream stream,
        StreamDeliveryTracker deliveryTracker,
        ReceivedClientDelivery delivery,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(deliveryTracker);
        ArgumentNullException.ThrowIfNull(delivery);

        deliveryTracker.RecordLeaseExpiry(delivery.DeliveryId, delivery.BrokerInfo.LeaseExpiresAt);
        try
        {
            DeliveryDispatchResult dispatchResult;
            CancellationTokenSource heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(streamAbortToken);
            Task? heartbeatTask = StartLeaseHeartbeat(
                stream,
                delivery.DeliveryId,
                delivery.BrokerInfo.LeaseExpiresAt,
                deliveryTracker,
                heartbeatCts.Token);
            try
            {
                dispatchResult = await _dispatcher
                    .DispatchWithOutcomeAsync(endpoint, delivery, streamAbortToken, stopAcceptingToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                await StopLeaseHeartbeatAsync(heartbeatCts, heartbeatTask).ConfigureAwait(false);
            }

            await SettleAndRecordAsync(stream, endpoint, dispatchResult.Settlement, streamAbortToken).ConfigureAwait(false);
            await ReplenishCreditsAsync(
                endpoint,
                stream,
                deliveryTracker,
                [delivery.DeliveryId],
                dispatchResult.Outcome,
                stopAcceptingToken,
                streamAbortToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested || streamAbortToken.IsCancellationRequested)
        {
            // Aborted after ShutdownTimeout, graceful stop during credit replenishment, or stream drop.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogDeliveryProcessingError(_logger, endpoint.EndpointName, delivery.DeliveryId, ex);
        }
        finally
        {
            deliveryTracker.UnregisterDelivery(delivery.DeliveryId);
        }
    }

    public async Task ExecuteBatchCandidateAsync(
        ClientEndpointRegistration endpoint,
        IBrokerConsumeStream stream,
        StreamDeliveryTracker deliveryTracker,
        StreamBatchCoordinator batchCoordinator,
        ReceivedClientDelivery delivery,
        Action onCompleted,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(deliveryTracker);
        ArgumentNullException.ThrowIfNull(batchCoordinator);
        ArgumentNullException.ThrowIfNull(delivery);
        ArgumentNullException.ThrowIfNull(onCompleted);

        deliveryTracker.RecordLeaseExpiry(delivery.DeliveryId, delivery.BrokerInfo.LeaseExpiresAt);
        CancellationTokenSource heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(streamAbortToken);
        Task? heartbeatTask = StartLeaseHeartbeat(
            stream,
            delivery.DeliveryId,
            delivery.BrokerInfo.LeaseExpiresAt,
            deliveryTracker,
            heartbeatCts.Token);
        bool buffered = false;

        try
        {
            BatchCandidateResult candidate = await _dispatcher
                .PrepareBatchCandidateAsync(endpoint, delivery, onCompleted, streamAbortToken, stopAcceptingToken)
                .ConfigureAwait(false);

            if (candidate.Kind == BatchCandidateKind.ReadyToBuffer && candidate.Item is { } item)
            {
                item.AttachHeartbeat(heartbeatCts, heartbeatTask);
                if (batchCoordinator.TryEnqueue(item.MessageTypeUrn, item))
                {
                    buffered = true;
                    return;
                }

                await item.StopHeartbeatAsync().ConfigureAwait(false);
                item.SignalCompleted();
                return;
            }

            await StopLeaseHeartbeatAsync(heartbeatCts, heartbeatTask).ConfigureAwait(false);

            if (candidate.Settlement is { } settlementResult)
            {
                await SettleAndRecordAsync(stream, endpoint, settlementResult.Settlement, streamAbortToken).ConfigureAwait(false);
                await ReplenishCreditsAsync(
                    endpoint,
                    stream,
                    deliveryTracker,
                    [delivery.DeliveryId],
                    settlementResult.Outcome,
                    stopAcceptingToken,
                    streamAbortToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested || streamAbortToken.IsCancellationRequested)
        {
            if (!buffered)
            {
                await StopLeaseHeartbeatAsync(heartbeatCts, heartbeatTask).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (!buffered)
            {
                await StopLeaseHeartbeatAsync(heartbeatCts, heartbeatTask).ConfigureAwait(false);
            }

            LogDeliveryProcessingError(_logger, endpoint.EndpointName, delivery.DeliveryId, ex);
        }
        finally
        {
            if (!buffered)
            {
                deliveryTracker.UnregisterDelivery(delivery.DeliveryId);
                onCompleted();
            }
        }
    }

    public async Task ExecuteBatchAsync(
        ClientEndpointRegistration endpoint,
        IBrokerConsumeStream stream,
        StreamDeliveryTracker deliveryTracker,
        Type messageType,
        IReadOnlyList<BufferedBatchItem> items,
        BatchCompletionMode completionMode,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(deliveryTracker);
        ArgumentNullException.ThrowIfNull(messageType);
        ArgumentNullException.ThrowIfNull(items);

        try
        {
            BatchDispatchOutcome outcome = await _dispatcher
                .DispatchBatchAsync(endpoint, messageType, items, completionMode, streamAbortToken, stopAcceptingToken)
                .ConfigureAwait(false);

            for (int i = 0; i < items.Count; i++)
            {
                await items[i].StopHeartbeatAsync().ConfigureAwait(false);
            }

            // Settle in order so items 0..N-2 commit before item N-1 (which carries batch-level outgoing messages).
            for (int i = 0; i < items.Count; i++)
            {
                await SettleAndRecordAsync(stream, endpoint, outcome.ItemResults[i].Settlement, streamAbortToken).ConfigureAwait(false);
            }

            var deliveryIds = new string[items.Count];
            for (int i = 0; i < items.Count; i++)
            {
                deliveryIds[i] = items[i].Delivery.DeliveryId;
            }

            await ReplenishCreditsAsync(
                endpoint,
                stream,
                deliveryTracker,
                deliveryIds,
                outcome.ResilienceOutcome,
                stopAcceptingToken,
                streamAbortToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested || streamAbortToken.IsCancellationRequested)
        {
            // Aborted after ShutdownTimeout, graceful stop during credit replenishment, or stream drop.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogDeliveryProcessingError(_logger, endpoint.EndpointName, items[0].Delivery.DeliveryId, ex);
        }
        finally
        {
            for (int i = 0; i < items.Count; i++)
            {
                await items[i].StopHeartbeatAsync().ConfigureAwait(false);
                deliveryTracker.UnregisterDelivery(items[i].Delivery.DeliveryId);
                items[i].SignalCompleted();
            }
        }
    }

    private Task? StartLeaseHeartbeat(
        IBrokerConsumeStream stream,
        string deliveryId,
        DateTimeOffset leaseExpiresAt,
        StreamDeliveryTracker deliveryTracker,
        CancellationToken heartbeatToken) =>
        _heartbeater.StartIfEnabled(
            stream,
            deliveryId,
            leaseExpiresAt,
            _deliveryLeaseHeartbeatInterval,
            deliveryTracker,
            heartbeatToken);

    private static async Task StopLeaseHeartbeatAsync(CancellationTokenSource heartbeatCts, Task? heartbeatTask)
    {
        try
        {
            await heartbeatCts.CancelAsync().ConfigureAwait(false);
            if (heartbeatTask is not null)
            {
                try
                {
                    await heartbeatTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected once consumer finishes.
                }
            }
        }
        finally
        {
            heartbeatCts.Dispose();
        }
    }

    private async Task SettleAndRecordAsync(
        IBrokerConsumeStream stream,
        ClientEndpointRegistration endpoint,
        DeliverySettlementRequest settlement,
        CancellationToken streamAbortToken)
    {
        await stream.SendSettlementAsync(settlement, streamAbortToken).ConfigureAwait(false);
        RecordSettlementMetrics(endpoint, settlement);
    }

    private async Task ReplenishCreditsAsync(
        ClientEndpointRegistration endpoint,
        IBrokerConsumeStream stream,
        StreamDeliveryTracker deliveryTracker,
        string[] deliveryIds,
        ResilienceOutcome outcome,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        // Only replenish flow-control credits if not shutting down, draining, half-closing, or dropped.
        if (stopAcceptingToken.IsCancellationRequested
            || deliveryTracker.IsDraining
            || deliveryTracker.IsRequestsClosing
            || streamAbortToken.IsCancellationRequested)
        {
            return;
        }

        EndpointResiliencePipeline pipeline = _resilienceRegistry?.GetForEndpoint(endpoint.EndpointName)
            ?? EndpointResiliencePipeline.Empty;

        int creditsToGrant;
        if (pipeline.KillSwitch is { } killSwitch)
        {
            creditsToGrant = deliveryIds.Length == 1
                ? killSwitch.RecordOutcomeAndGetCreditsToGrant(deliveryIds[0], outcome)
                : killSwitch.RecordBatchOutcomeAndGetCreditsToGrant(deliveryIds, outcome);
        }
        else
        {
            creditsToGrant = deliveryIds.Length;
        }

        if (creditsToGrant > 0)
        {
            using var creditGrantCts = CancellationTokenSource.CreateLinkedTokenSource(stopAcceptingToken, streamAbortToken);
            if (pipeline.RateLimiter is { } rateLimiter)
            {
                await rateLimiter.WaitForCapacityAsync(creditGrantCts.Token).ConfigureAwait(false);
            }

            await stream.GrantCreditsAsync(creditsToGrant, creditGrantCts.Token).ConfigureAwait(false);
        }
    }

    private void RecordSettlementMetrics(ClientEndpointRegistration endpoint, DeliverySettlementRequest settlement)
    {
        if (!settlement.IsAck)
        {
            if (settlement.NackAction == ClientNackAction.DeadLetter
                && settlement.FaultPublishes is { Count: > 0 } faultPublishes)
            {
                ServiceBrokerMetrics.RecordFaultPublished(endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Client, faultPublishes.Count);
                LogFaultEventPublished(_logger, endpoint.EndpointName, settlement.DeliveryId, faultPublishes.Count);
            }

            return;
        }

        if (settlement.DownstreamSends is { Count: > 0 } sends)
        {
            foreach (OutgoingTransportMessage send in sends)
            {
                string destination = ServiceBrokerDiagnostics.GetMetricDestinationName(
                    send.EndpointName,
                    TemporaryEndpointSlugGenerator.HasTemporaryPrefix(send.EndpointName));
                ServiceBrokerMetrics.RecordMessageSent(destination, ServiceBrokerDiagnostics.Components.Client);
            }
        }

        if (settlement.DownstreamPublishes is { Count: > 0 } publishes)
        {
            foreach (OutgoingTransportMessage pub in publishes)
            {
                if (pub.MessageTypes.Count > 0)
                {
                    ServiceBrokerMetrics.RecordMessagePublished(pub.MessageTypes[0], ServiceBrokerDiagnostics.Components.Client);
                }
            }
        }
    }

    [LoggerMessage(
        EventId = ClientLogEventIds.FaultEventPublished,
        EventName = "FaultEventPublished",
        Level = LogLevel.Information,
        Message = "Attached {FaultCount} Fault<T> event(s) to dead-letter settlement for delivery '{DeliveryId}' on endpoint '{EndpointName}'.")]
    private static partial void LogFaultEventPublished(ILogger logger, string endpointName, string deliveryId, int faultCount);

    [LoggerMessage(
        EventId = 3003,
        Level = LogLevel.Error,
        Message = "Failed to settle delivery '{DeliveryId}' on endpoint '{EndpointName}'.")]
    private static partial void LogDeliveryProcessingError(ILogger logger, string endpointName, string deliveryId, Exception exception);
}
