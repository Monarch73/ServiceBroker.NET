namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Represents a persistent open broker connection session capable of starting multiple sequential
/// non-owning <c>ReadCommitted</c> transactions and scrubbing connection pools after transient transport errors.
/// </summary>
public interface IBrokerConnectionSession : IAsyncDisposable
{
    /// <summary>
    /// Gets a value indicating whether the underlying connection is currently open.
    /// </summary>
    bool IsOpen { get; }

    /// <summary>
    /// Starts a new <c>ReadCommitted</c> transaction tied to this persistent session.
    /// Disposing the returned <see cref="IBrokerTransactionContext"/> ends only the transaction and does not dispose this session.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel beginning the transaction.</param>
    /// <returns>A non-connection-owning <see cref="IBrokerTransactionContext"/>.</returns>
    ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Clears the underlying connection pool when <paramref name="exception"/> indicates a non-deadlock
    /// transient transport failure so poisoned sockets are not recycled.
    /// </summary>
    /// <param name="exception">The exception observed during session execution.</param>
    void ClearPoolOnTransientError(Exception exception);
}
