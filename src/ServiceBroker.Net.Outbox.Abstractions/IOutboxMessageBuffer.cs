namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Scoped buffer staging outgoing <see cref="OutboxMessageRecord"/> entries into the current unit of work
/// so they commit atomically with domain state changes.
/// </summary>
public interface IOutboxMessageBuffer
{
    /// <summary>
    /// Enqueues an outgoing outbox message into the active unit of work.
    /// </summary>
    /// <param name="message">The prepared outbox message record.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    ValueTask EnqueueAsync(OutboxMessageRecord message, CancellationToken cancellationToken = default);
}
