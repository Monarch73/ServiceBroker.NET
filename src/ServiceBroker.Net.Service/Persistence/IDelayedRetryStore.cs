using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for Tier 2 delayed redelivery payloads (<c>[sb].[DelayedRetryState]</c>;
/// <c>FR-037</c>, <c>ADR-008</c>).
/// </summary>
public interface IDelayedRetryStore
{
    /// <summary>
    /// Persists a scheduled delayed-redelivery payload inside the caller's active <c>RECEIVE</c> transaction.
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="conversationHandle">The <c>DialogTimer</c> self-dialog conversation handle.</param>
    /// <param name="targetService">The target endpoint Service Broker service URI.</param>
    /// <param name="partitionKey">Optional partition key from the original message.</param>
    /// <param name="envelopeBody">The serialized <c>MessageEnvelope</c> UTF-8 JSON bytes.</param>
    /// <param name="scheduledAtUtc">The UTC timestamp when the retry was scheduled.</param>
    /// <param name="dueAtUtc">The UTC timestamp when the timer is due to fire.</param>
    /// <param name="attemptNumber">The redelivery attempt number.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task InsertAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        string targetService,
        string? partitionKey,
        ReadOnlyMemory<byte> envelopeBody,
        DateTime scheduledAtUtc,
        DateTime dueAtUtc,
        int attemptNumber,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically deletes and returns the delayed-redelivery payload associated with <paramref name="conversationHandle"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="conversationHandle">The <c>DialogTimer</c> conversation handle.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The deleted entry if found; otherwise <see langword="null"/>.</returns>
    Task<DelayedRetryEntry?> DeleteAndReturnAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        CancellationToken cancellationToken = default);
}
