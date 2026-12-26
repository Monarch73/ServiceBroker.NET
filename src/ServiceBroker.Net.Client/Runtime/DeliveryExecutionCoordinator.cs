using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Coordinates per-delivery lease tracking, optional heartbeating, message dispatch, settlement transmission,
/// downstream metrics, and flow-control credit replenishment.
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
            using var heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(streamAbortToken);
            Task? heartbeatTask = _heartbeater.StartIfEnabled(
                stream,
                delivery.DeliveryId,
                delivery.BrokerInfo.LeaseExpiresAt,
                _deliveryLeaseHeartbeatInterval,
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

            await stream.SendSettlementAsync(dispatchResult.Settlement, streamAbortToken).ConfigureAwait(false);
            RecordSettlementMetrics(endpoint, dispatchResult.Settlement);

            // Only replenish flow-control credit if not shutting down, draining, half-closing, or dropped.
            if (!stopAcceptingToken.IsCancellationRequested
                && !deliveryTracker.IsDraining
                && !deliveryTracker.IsRequestsClosing
                && !streamAbortToken.IsCancellationRequested)
            {
                EndpointResiliencePipeline pipeline = _resilienceRegistry?.GetForEndpoint(endpoint.EndpointName)
                    ?? EndpointResiliencePipeline.Empty;

                int creditsToGrant = pipeline.KillSwitch is { } killSwitch
                    ? killSwitch.RecordOutcomeAndGetCreditsToGrant(delivery.DeliveryId, dispatchResult.Outcome)
                    : 1;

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
