namespace ServiceBroker.Net.Testing;

/// <summary>
/// Thread-safe, awaitable observation list recorded by <see cref="ITestHarness"/>.
/// Probe timeouts always use wall-clock <see cref="TimeProvider.System"/> so tests with frozen virtual clocks never deadlock.
/// </summary>
/// <typeparam name="TItem">The observed record type.</typeparam>
public interface IMessageProbeList<TItem>
{
    /// <summary>
    /// Gets the current number of recorded items.
    /// </summary>
    int Count { get; }

    /// <summary>
    /// Returns a point-in-time immutable snapshot of all recorded items.
    /// </summary>
    /// <returns>A copied list containing the currently recorded items.</returns>
    IReadOnlyList<TItem> Snapshot();

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for at least one recorded item matching <paramref name="predicate"/>.
    /// </summary>
    /// <param name="predicate">Optional filter predicate; when <see langword="null"/>, matches any item.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns><see langword="true"/> if a matching item was observed before timeout; otherwise <see langword="false"/>.</returns>
    Task<bool> AnyAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for at least one recorded item whose message payload is assignable to <typeparamref name="TMessage"/> and matches <paramref name="predicate"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message payload contract type to match (supports polymorphic assignability).</typeparam>
    /// <param name="predicate">Optional payload filter predicate; when <see langword="null"/>, matches any payload of <typeparamref name="TMessage"/>.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns><see langword="true"/> if a matching message was observed before timeout; otherwise <see langword="false"/>.</returns>
    Task<bool> AnyAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for the first recorded item matching <paramref name="predicate"/>.
    /// </summary>
    /// <param name="predicate">Optional filter predicate; when <see langword="null"/>, matches the first recorded item.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns>The first matching item if observed before timeout; otherwise <see langword="null"/>.</returns>
    Task<TItem?> FirstOrDefaultAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for at least one match, then waits <see cref="TestHarnessOptions.TestInactivityTimeout"/> for additional matches to settle before returning.
    /// </summary>
    /// <param name="predicate">Optional filter predicate; when <see langword="null"/>, matches all items.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns>All matching items collected before the inactivity window elapsed, or an empty list on timeout.</returns>
    Task<IReadOnlyList<TItem>> SelectAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for at least one matching payload of <typeparamref name="TMessage"/>, then waits <see cref="TestHarnessOptions.TestInactivityTimeout"/> for additional matches to settle before returning.
    /// </summary>
    /// <typeparam name="TMessage">The message payload contract type to match (supports polymorphic assignability).</typeparam>
    /// <param name="predicate">Optional payload filter predicate; when <see langword="null"/>, matches any payload of <typeparamref name="TMessage"/>.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns>All matching items collected before the inactivity window elapsed, or an empty list on timeout.</returns>
    Task<IReadOnlyList<TItem>> SelectAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Removes all recorded items from this probe list.
    /// </summary>
    void Clear();
}
