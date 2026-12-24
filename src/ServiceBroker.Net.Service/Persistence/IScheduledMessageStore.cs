using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction over <c>[sb].[ScheduledMessages]</c> supporting atomic PK-first claim/cancel
/// and read-only management inspection.
/// </summary>
public interface IScheduledMessageStore
{
    /// <summary>
    /// Inserts a new pending scheduled message row inside <paramref name="transaction"/>.
    /// </summary>
    Task InsertAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid tokenId,
        Guid conversationHandle,
        ScheduledMessageOperationKind operationKind,
        string? targetEndpoint,
        string? partitionKey,
        IReadOnlyList<string>? messageTypes,
        ReadOnlyMemory<byte> envelopeJsonUtf8,
        DateTime scheduledEnqueueTimeUtc,
        DateTime createdAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically claims a pending scheduled message associated with <paramref name="conversationHandle"/> for dispatch,
    /// using PK-first locking to prevent lock-order inversion deadlocks against concurrent cancellation.
    /// </summary>
    Task<ScheduledMessageEntry?> ClaimForDispatchAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        bool deleteOnCompletion,
        DateTime dispatchedAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically cancels a pending scheduled message identified by <paramref name="tokenId"/>,
    /// returning its <c>ConversationHandle</c> if cancelled or <see langword="null"/> otherwise.
    /// </summary>
    Task<Guid?> CancelAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid tokenId,
        bool deleteOnCompletion,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns up to <paramref name="maxCount"/> pending scheduled messages ordered by scheduled enqueue time ascending.
    /// </summary>
    Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(
        string schemaName,
        int maxCount,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the total count of pending scheduled messages.
    /// </summary>
    Task<long> CountPendingAsync(
        string schemaName,
        CancellationToken cancellationToken = default);
}
