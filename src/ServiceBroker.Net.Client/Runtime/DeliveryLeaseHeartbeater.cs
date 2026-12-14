using ServiceBroker.Net.Client.Transport;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Manages adaptive per-delivery lease heartbeat loops while consumer execution is in progress.
/// </summary>
internal sealed class DeliveryLeaseHeartbeater
{
    private const int AdaptiveHeartbeatLeaseMultiplier = 2;
    private const double MinAdaptiveHeartbeatIntervalMs = 100.0;
    private const double AdaptiveHeartbeatLeaseDivisor = 3.0;

    private readonly TimeProvider _timeProvider;

    public DeliveryLeaseHeartbeater(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
    }

    public Task? StartIfEnabled(
        IBrokerConsumeStream stream,
        string deliveryId,
        DateTimeOffset initialLeaseExpiresAt,
        TimeSpan configuredInterval,
        StreamDeliveryTracker deliveryTracker,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        ArgumentNullException.ThrowIfNull(deliveryTracker);

        if (configuredInterval == Timeout.InfiniteTimeSpan || configuredInterval <= TimeSpan.Zero)
        {
            return null;
        }

        return RunLoopAsync(
            stream,
            deliveryId,
            initialLeaseExpiresAt,
            configuredInterval,
            deliveryTracker,
            _timeProvider,
            cancellationToken);
    }

    internal static TimeSpan ComputeInterval(
        StreamDeliveryTracker deliveryTracker,
        string deliveryId,
        DateTimeOffset fallbackLeaseExpiresAt,
        TimeSpan configuredInterval,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(deliveryTracker);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        ArgumentNullException.ThrowIfNull(timeProvider);

        DateTimeOffset leaseExpiresAt = deliveryTracker.TryGetLeaseExpiry(deliveryId) ?? fallbackLeaseExpiresAt;
        TimeSpan remaining = leaseExpiresAt - timeProvider.GetUtcNow();
        if (remaining > TimeSpan.Zero && remaining < configuredInterval * AdaptiveHeartbeatLeaseMultiplier)
        {
            TimeSpan clamped = TimeSpan.FromMilliseconds(Math.Max(MinAdaptiveHeartbeatIntervalMs, remaining.TotalMilliseconds / AdaptiveHeartbeatLeaseDivisor));
            return clamped < configuredInterval ? clamped : configuredInterval;
        }

        return configuredInterval;
    }

    private static async Task RunLoopAsync(
        IBrokerConsumeStream stream,
        string deliveryId,
        DateTimeOffset initialLeaseExpiresAt,
        TimeSpan configuredInterval,
        StreamDeliveryTracker deliveryTracker,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                TimeSpan interval = ComputeInterval(
                    deliveryTracker,
                    deliveryId,
                    initialLeaseExpiresAt,
                    configuredInterval,
                    timeProvider);
                await Task.Delay(interval, timeProvider, cancellationToken).ConfigureAwait(false);
                await stream.SendHeartbeatAsync(deliveryId, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Normal completion once consumer settles.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Stream dropped; supervisor loop handles reconnect and Service rolls back unsettled SQL tx.
        }
    }
}
