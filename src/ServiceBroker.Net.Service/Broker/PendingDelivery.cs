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
