namespace ServiceBroker.Net.Service.Broker;

internal sealed class CreditWindow : IDisposable
{
    private readonly Lock _gate = new();
    private readonly SemaphoreSlim _semaphore;
    private int _outstanding;

    public CreditWindow(int initialCredits)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCredits);
        _semaphore = new SemaphoreSlim(initialCredits, int.MaxValue);
    }

    public int CurrentAvailable => _semaphore.CurrentCount;

    public int OutstandingCount
    {
        get
        {
            lock (_gate)
            {
                return _outstanding;
            }
        }
    }

    public Task WaitAsync(CancellationToken cancellationToken) => _semaphore.WaitAsync(cancellationToken);

    public bool TryWaitZero() => _semaphore.Wait(0);

    public void MarkDelivered()
    {
        lock (_gate)
        {
            _outstanding++;
        }
    }

    public int GrantFromClient(int additionalCredits)
    {
        if (additionalCredits <= 0)
        {
            return 0;
        }

        int granted;
        lock (_gate)
        {
            // Wire GrantCredits has no delivery_id, so decrementing reclaimed debt without correlation
            // would risk starving credits if a timed-out client never sends GrantCredits.
            if (_outstanding <= 0)
            {
                return 0;
            }

            granted = Math.Min(additionalCredits, _outstanding);
            _outstanding -= granted;
        }

        if (granted > 0)
        {
            _semaphore.Release(granted);
        }

        return granted;
    }

    public bool TryReclaimOne()
    {
        lock (_gate)
        {
            if (_outstanding <= 0)
            {
                return false;
            }

            _outstanding--;
        }

        _semaphore.Release(1);
        return true;
    }

    public void ReturnUnused(int unusedCredits)
    {
        if (unusedCredits > 0)
        {
            _semaphore.Release(unusedCredits);
        }
    }

    public void Dispose() => _semaphore.Dispose();
}
