using System.Collections.Concurrent;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Tracks per-stream delivery state, draining and half-close flags, in-flight tasks, and monotonic lease expirations.
/// </summary>
internal sealed class StreamDeliveryTracker
{
    private int _draining;
    private int _requestsClosing;
    private readonly ConcurrentDictionary<string, Task> _inFlightTasks = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> _deliveryLeaseExpiryTicks = new(StringComparer.Ordinal);

    public bool IsDraining => Volatile.Read(ref _draining) != 0;

    public bool IsRequestsClosing => Volatile.Read(ref _requestsClosing) != 0;

    public void TrackInFlight(string deliveryId, Task completionTask)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        ArgumentNullException.ThrowIfNull(completionTask);
        _inFlightTasks[deliveryId] = completionTask;
    }

    public void CompleteInFlight(string deliveryId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        _inFlightTasks.TryRemove(deliveryId, out _);
    }

    public Task[] SnapshotInFlightTasks() => [.. _inFlightTasks.Values];

    public void MarkDraining() => Interlocked.Exchange(ref _draining, 1);

    public void MarkRequestsClosing() => Interlocked.Exchange(ref _requestsClosing, 1);

    public void RecordLeaseExpiry(string deliveryId, DateTimeOffset leaseExpiresAt)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        _deliveryLeaseExpiryTicks.AddOrUpdate(
            deliveryId,
            static (_, ticks) => ticks,
            static (_, current, ticks) => Math.Max(current, ticks),
            leaseExpiresAt.UtcTicks);
    }

    public DateTimeOffset? TryGetLeaseExpiry(string deliveryId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        return _deliveryLeaseExpiryTicks.TryGetValue(deliveryId, out long ticks)
            ? new DateTimeOffset(ticks, TimeSpan.Zero)
            : null;
    }

    public void UnregisterDelivery(string deliveryId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        _deliveryLeaseExpiryTicks.TryRemove(deliveryId, out _);
    }

    public async Task WaitForInFlightAsync(TimeSpan graceTimeout, TimeProvider timeProvider, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);

        Task[] inFlight = SnapshotInFlightTasks();
        if (inFlight.Length == 0)
        {
            return;
        }

        using var timeoutCts = new CancellationTokenSource(graceTimeout, timeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            await Task.WhenAll(inFlight).WaitAsync(linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Bounded cleanup wait elapsed or host aborted.
        }
        catch (TimeoutException)
        {
            // Defensive guard if timeout elapsed.
        }
    }
}
