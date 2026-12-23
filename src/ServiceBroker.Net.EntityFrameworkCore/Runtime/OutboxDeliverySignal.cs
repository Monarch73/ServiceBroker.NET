using Microsoft.EntityFrameworkCore;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

/// <summary>
/// Singleton <see cref="TimeProvider"/>-aware async wakeup signal notifying
/// <see cref="OutboxDeliveryService{TDbContext}"/> when new outbox messages are committed.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class OutboxDeliverySignal<TDbContext>
    where TDbContext : DbContext
{
    private readonly Lock _gate = new();
    private TaskCompletionSource? _waiter;
    private bool _signaled;

    /// <summary>
    /// Wakes a waiting delivery loop immediately, or remembers the signal if no loop is currently awaiting.
    /// </summary>
    public void Notify()
    {
        TaskCompletionSource? waiter;
        lock (_gate)
        {
            waiter = _waiter;
            if (waiter is null)
            {
                _signaled = true;
                return;
            }

            _waiter = null;
        }

        if (!waiter.TrySetResult())
        {
            lock (_gate)
            {
                _signaled = true;
            }
        }
    }

    /// <summary>
    /// Waits until <see cref="Notify"/> is called, <paramref name="delay"/> elapses on <paramref name="timeProvider"/>,
    /// or <paramref name="cancellationToken"/> is canceled.
    /// </summary>
    /// <param name="delay">Maximum time to wait before waking for the next poll cycle.</param>
    /// <param name="timeProvider">The <see cref="TimeProvider"/> controlling timer scheduling.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task WaitAsync(
        TimeSpan delay,
        TimeProvider timeProvider,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);

        cancellationToken.ThrowIfCancellationRequested();

        TaskCompletionSource tcs;
        lock (_gate)
        {
            if (_signaled)
            {
                _signaled = false;
                return;
            }

            tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiter = tcs;
        }

        if (delay == TimeSpan.Zero)
        {
            ClearWaiterIfCurrent(tcs);
            return;
        }

        using ITimer timer = timeProvider.CreateTimer(
            static state =>
            {
                if (state is TaskCompletionSource source)
                {
                    source.TrySetResult();
                }
            },
            tcs,
            delay,
            Timeout.InfiniteTimeSpan);

        using CancellationTokenRegistration registration = cancellationToken.Register(
            static (state, ct) =>
            {
                if (state is TaskCompletionSource source)
                {
                    source.TrySetCanceled(ct);
                }
            },
            tcs);

        try
        {
            await tcs.Task.ConfigureAwait(false);
        }
        finally
        {
            ClearWaiterIfCurrent(tcs);
        }
    }

    private void ClearWaiterIfCurrent(TaskCompletionSource candidate)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_waiter, candidate))
            {
                _waiter = null;
            }
        }
    }
}
