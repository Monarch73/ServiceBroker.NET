namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Per-endpoint deadlock recovery gate that stays lock-free during normal operation and temporarily
/// serializes settlement commits to single-flight after a SQL Error <c>1205</c> deadlock so concurrent
/// workers do not rack up 5 consecutive rollbacks and disable the receive queue.
/// Holds single-flight for a stabilization window of consecutive clean commits to prevent sawtooth re-collision.
/// </summary>
internal sealed class EndpointDeadlockRecoveryGate : IDisposable
{
    /// <summary>Default number of consecutive clean commits required before leaving single-flight recovery.</summary>
    public const int DefaultRecoveryCommitWindow = 4;

    private readonly SemaphoreSlim _singleFlightGate = new(1, 1);
    private readonly int _recoveryCommitWindow;
    private int _remainingRecoveryCommits;
    private int _consecutiveDeadlocks;
    private int _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointDeadlockRecoveryGate"/> class.
    /// </summary>
    /// <param name="recoveryCommitWindow">Consecutive clean commits required to exit recovery mode (minimum 1).</param>
    public EndpointDeadlockRecoveryGate(int recoveryCommitWindow = DefaultRecoveryCommitWindow)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(recoveryCommitWindow, 1);
        _recoveryCommitWindow = recoveryCommitWindow;
    }

    /// <summary>Gets whether single-flight deadlock recovery mode is currently active.</summary>
    public bool IsRecovering => Volatile.Read(ref _remainingRecoveryCommits) > 0;

    /// <summary>Gets the current count of consecutive deadlocks since the last committed non-empty batch.</summary>
    public int ConsecutiveDeadlocks => Volatile.Read(ref _consecutiveDeadlocks);

    /// <summary>Activates recovery mode for the full stabilization window and increments the consecutive deadlock counter.</summary>
    public int NotifyDeadlock()
    {
        Volatile.Write(ref _remainingRecoveryCommits, _recoveryCommitWindow);
        return Interlocked.Increment(ref _consecutiveDeadlocks);
    }

    /// <summary>
    /// Ensures single-flight recovery mode is active for the full stabilization window without double-incrementing
    /// the consecutive deadlock counter if the deadlock was already recorded in the batch execution path.
    /// </summary>
    public void EnsureRecovering()
    {
        Volatile.Write(ref _remainingRecoveryCommits, _recoveryCommitWindow);
        Interlocked.CompareExchange(ref _consecutiveDeadlocks, 1, 0);
    }

    /// <summary>
    /// Resets the consecutive deadlock counter and advances the stabilization window by one clean commit.
    /// Recovery mode exits once the configured number of consecutive clean commits have completed.
    /// </summary>
    public void NotifyCommitSucceeded()
    {
        Volatile.Write(ref _consecutiveDeadlocks, 0);
        while (true)
        {
            int current = Volatile.Read(ref _remainingRecoveryCommits);
            if (current <= 0)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _remainingRecoveryCommits, current - 1, current) == current)
            {
                return;
            }
        }
    }

    /// <summary>Acquires the single-flight recovery semaphore.</summary>
    public Task WaitSingleFlightAsync(CancellationToken cancellationToken) =>
        _singleFlightGate.WaitAsync(cancellationToken);

    /// <summary>Releases the single-flight recovery semaphore.</summary>
    public void ReleaseSingleFlight() =>
        _singleFlightGate.Release();

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _singleFlightGate.Dispose();
        }
    }
}
