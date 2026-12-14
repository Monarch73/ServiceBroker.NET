using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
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
    private readonly ClientConfigurationSnapshot _config;
    private readonly ILogger _logger;

    public DeliveryExecutionCoordinator(
        MessageDispatcher dispatcher,
        DeliveryLeaseHeartbeater heartbeater,
        ClientConfigurationSnapshot config,
        ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(heartbeater);
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(logger);

        _dispatcher = dispatcher;
        _heartbeater = heartbeater;
        _config = config;
        _logger = logger;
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
            DeliverySettlementRequest settlement;
            using var heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(streamAbortToken);
            Task? heartbeatTask = _heartbeater.StartIfEnabled(
                stream,
                delivery.DeliveryId,
                delivery.BrokerInfo.LeaseExpiresAt,
                _config.Options.DeliveryLeaseHeartbeatInterval,
                deliveryTracker,
                heartbeatCts.Token);
            try
            {
                settlement = await _dispatcher
                    .DispatchAsync(endpoint, delivery, streamAbortToken)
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

            await stream.SendSettlementAsync(settlement, streamAbortToken).ConfigureAwait(false);
            RecordAckMetrics(settlement);

            // Only replenish flow-control credit if not shutting down, draining, half-closing, or dropped.
            if (!stopAcceptingToken.IsCancellationRequested
                && !deliveryTracker.IsDraining
                && !deliveryTracker.IsRequestsClosing
                && !streamAbortToken.IsCancellationRequested)
            {
                using var creditGrantCts = CancellationTokenSource.CreateLinkedTokenSource(stopAcceptingToken, streamAbortToken);
                await stream.GrantCreditsAsync(1, creditGrantCts.Token).ConfigureAwait(false);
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

    private static void RecordAckMetrics(DeliverySettlementRequest settlement)
    {
        if (!settlement.IsAck)
        {
            return;
        }

        if (settlement.DownstreamSends is { Count: > 0 } sends)
        {
            foreach (OutgoingTransportMessage send in sends)
            {
                ServiceBrokerMetrics.RecordMessageSent(send.EndpointName, ServiceBrokerDiagnostics.Components.Client);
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
        EventId = 3003,
        Level = LogLevel.Error,
        Message = "Failed to settle delivery '{DeliveryId}' on endpoint '{EndpointName}'.")]
    private static partial void LogDeliveryProcessingError(ILogger logger, string endpointName, string deliveryId, Exception exception);
}
