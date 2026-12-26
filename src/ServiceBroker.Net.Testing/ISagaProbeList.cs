using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Thread-safe, awaitable probe list tracking observed saga instances of type <typeparamref name="TState"/>.
/// Probe timeouts always use wall-clock <see cref="TimeProvider.System"/> so tests with frozen virtual clocks never deadlock.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public interface ISagaProbeList<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Gets the current number of saga instances tracked in this probe list.
    /// </summary>
    int Count { get; }

    /// <summary>
    /// Returns a point-in-time immutable snapshot of all tracked saga instances.
    /// </summary>
    /// <returns>A copied list containing the currently tracked saga instances.</returns>
    IReadOnlyList<TState> Snapshot();

    /// <summary>
    /// Checks synchronously whether a saga with the given <paramref name="correlationId"/> is currently tracked.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <returns><see langword="true"/> if present; otherwise <see langword="false"/>.</returns>
    bool Contains(Guid correlationId);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for a saga with the given <paramref name="correlationId"/> to appear.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns><see langword="true"/> if observed before timeout; otherwise <see langword="false"/>.</returns>
    Task<bool> AnyAsync(Guid correlationId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for at least one saga instance matching <paramref name="predicate"/>.
    /// </summary>
    /// <param name="predicate">Optional filter predicate; when <see langword="null"/>, matches any tracked saga instance.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns><see langword="true"/> if a matching saga instance was observed before timeout; otherwise <see langword="false"/>.</returns>
    Task<bool> AnyAsync(Func<TState, bool>? predicate = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for at least one match, then waits
    /// <see cref="TestHarnessOptions.TestInactivityTimeout"/> for additional matches to settle before returning.
    /// </summary>
    /// <param name="predicate">Optional filter predicate; when <see langword="null"/>, matches all tracked saga instances.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns>All matching saga instances collected before the inactivity window elapsed, or an empty list on timeout.</returns>
    Task<IReadOnlyList<TState>> SelectAsync(Func<TState, bool>? predicate = null, CancellationToken cancellationToken = default);
}
