namespace ServiceBroker.Net.Service.Broker;

internal sealed class PendingDelivery(DateTimeOffset leaseExpiresAt, DateTimeOffset maxLeaseExpiry)
{
    private readonly Lock _leaseLock = new();
    private readonly TaskCompletionSource<DeliverySettlement> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private DateTimeOffset _leaseExpiresAt = leaseExpiresAt;

    public void TrySetAck(DeliveryAckPayload ack) =>
        _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Ack, Ack: ack));

    public void TrySetNack(DeliveryNackPayload nack) =>
        _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Nack, Nack: nack));

    public void TrySetAbandoned() =>
        _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Abandoned));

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
            if (!TryGetRemainingLeaseOrExpire(timeProvider, out TimeSpan remaining))
            {
                return await _tcs.Task.ConfigureAwait(false);
            }

            try
            {
                return await _tcs.Task.WaitAsync(remaining, timeProvider, abortToken).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // Re-check lease expiry or concurrent extension/settlement on next iteration.
            }
            catch (OperationCanceledException)
            {
                _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Abandoned));
                return await _tcs.Task.ConfigureAwait(false);
            }
        }
    }

    private bool TryGetRemainingLeaseOrExpire(TimeProvider timeProvider, out TimeSpan remaining)
    {
        lock (_leaseLock)
        {
            if (_tcs.Task.IsCompleted)
            {
                remaining = TimeSpan.Zero;
                return false;
            }

            remaining = _leaseExpiresAt - timeProvider.GetUtcNow();
            if (remaining <= TimeSpan.Zero)
            {
                _tcs.TrySetResult(new DeliverySettlement(SettlementKind.LeaseExpired));
                remaining = TimeSpan.Zero;
                return false;
            }

            return true;
        }
    }
}
