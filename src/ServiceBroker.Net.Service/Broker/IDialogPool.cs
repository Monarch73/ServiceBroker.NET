using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Abstraction over persistent, multi-slot SQL Server Service Broker dialog pools supporting
/// round-robin concurrency, deterministic partition affinity, graceful rotation, and handle recovery.
/// </summary>
public interface IDialogPool
{
    /// <summary>Gets the cumulative count of graceful dialog rotations performed by this pool.</summary>
    long RotationCount { get; }

    /// <summary>Gets the cumulative count of <c>NEW_BROKER</c> full-pool purges performed by this pool.</summary>
    long NewBrokerRecoveryCount { get; }

    /// <summary>
    /// Records the database's current <c>service_broker_guid</c> so subsequent <c>NEW_BROKER</c> resets can be detected.
    /// </summary>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Selects a slot index in <c>[0, effectivePoolSize - 1]</c> using deterministic hashing when
    /// <paramref name="partitionKey"/> is supplied, or lock-free round-robin when unordered.
    /// </summary>
    /// <param name="partitionKey">Optional ordering/partition key.</param>
    /// <param name="targetServiceOrEndpoint">Optional target endpoint name or Service Broker URI for per-route pool size overrides.</param>
    /// <returns>The selected zero-based slot index.</returns>
    int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null);

    /// <summary>
    /// Resolves any configured <see cref="EndpointRoutingOptions"/> matching a logical endpoint name or full Service Broker URI.
    /// </summary>
    /// <param name="targetServiceOrEndpoint">The logical endpoint name or Service Broker URI.</param>
    /// <returns>The matching <see cref="EndpointRoutingOptions"/>, or <see langword="null"/> if none is configured.</returns>
    EndpointRoutingOptions? ResolveRoutingOptions(string? targetServiceOrEndpoint);

    /// <summary>
    /// Acquires an active pooled dialog handle for <paramref name="targetServiceUri"/> and <paramref name="slotIndex"/>.
    /// </summary>
    /// <param name="model">The active topology model.</param>
    /// <param name="targetServiceUri">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based pool slot index.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The active <see cref="CachedDialogSlot"/> for the requested slot.</returns>
    Task<CachedDialogSlot> AcquireSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Acquires an active pooled dialog handle for <paramref name="targetServiceUri"/> and <paramref name="slotIndex"/>
    /// using an explicit Service Broker contract URI.
    /// </summary>
    /// <param name="model">The active topology model.</param>
    /// <param name="targetServiceUri">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based pool slot index.</param>
    /// <param name="contractUri">Optional explicit Service Broker contract URI.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The active <see cref="CachedDialogSlot"/> for the requested slot.</returns>
    Task<CachedDialogSlot> AcquireSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        string? contractUri,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Recovers from a closed, errored, or <c>NEW_BROKER</c>-invalidated conversation handle.
    /// </summary>
    /// <param name="model">The active topology model.</param>
    /// <param name="targetServiceUri">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based pool slot index.</param>
    /// <param name="failedHandle">The conversation handle that failed.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The replacement <see cref="CachedDialogSlot"/>.</returns>
    Task<CachedDialogSlot> RecoverBrokenSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        Guid failedHandle,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Recovers from a closed, errored, or <c>NEW_BROKER</c>-invalidated conversation handle
    /// using an explicit Service Broker contract URI.
    /// </summary>
    /// <param name="model">The active topology model.</param>
    /// <param name="targetServiceUri">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based pool slot index.</param>
    /// <param name="failedHandle">The conversation handle that failed.</param>
    /// <param name="contractUri">Optional explicit Service Broker contract URI.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The replacement <see cref="CachedDialogSlot"/>.</returns>
    Task<CachedDialogSlot> RecoverBrokenSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        Guid failedHandle,
        string? contractUri,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends <paramref name="messageBody"/> over a pooled dialog slot on <paramref name="transaction"/>,
    /// transparently recovering from broken/errored handles and <c>NEW_BROKER</c> resets.
    /// </summary>
    /// <param name="model">The active topology model.</param>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="targetServiceUri">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based pool slot index.</param>
    /// <param name="messageTypeUri">The Service Broker message type URI.</param>
    /// <param name="messageBody">The serialized message body bytes.</param>
    /// <param name="contractUri">Optional explicit Service Broker contract URI.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task SendWithRecoveryAsync(
        TopologyModel model,
        IBrokerTransactionContext transaction,
        string targetServiceUri,
        int slotIndex,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        string? contractUri = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes a closed or errored conversation handle from the in-memory cache and optionally deletes any matching
    /// persisted pool row using the caller's active transaction.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="conversationHandle">The conversation handle to invalidate.</param>
    /// <param name="transaction">Optional active broker transaction context.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task InvalidateHandleAsync(
        string schemaName,
        Guid conversationHandle,
        IBrokerTransactionContext? transaction = null,
        CancellationToken cancellationToken = default);
}
