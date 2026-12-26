using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Abstraction over the durable Publish/Subscribe registry supporting cached polymorphic subscriber lookup,
/// startup upserts, and management inspection/deletion.
/// </summary>
public interface ISubscriptionRegistry
{
    /// <summary>
    /// Idempotently upserts all logical message type URNs subscribed by <paramref name="endpointName"/> into
    /// the subscription store and invalidates the local cache immediately.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="subscriberServiceUri">The subscriber Service Broker service URI.</param>
    /// <param name="endpointName">The logical subscriber endpoint name.</param>
    /// <param name="subscribedMessageTypes">The logical message type URNs handled by the endpoint.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task UpsertSubscriptionsAsync(
        string schemaName,
        string subscriberServiceUri,
        string endpointName,
        IEnumerable<string> subscribedMessageTypes,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Resolves all unique subscribed Service Broker service URIs matching any logical URN in <paramref name="messageTypes"/>.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="messageTypes">The message type URNs to resolve subscribers for.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The deduplicated list of subscriber Service Broker service URIs.</returns>
    Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
        string schemaName,
        IReadOnlyList<string> messageTypes,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Immediately invalidates the in-memory subscription cache so the next publish refreshes from persistence.
    /// </summary>
    void InvalidateCache();

    /// <summary>
    /// Lists all durable subscription rows currently stored.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The stored subscription records.</returns>
    Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
        string schemaName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Permanently removes a subscription row and invalidates the local cache.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="messageType">The subscribed logical message type URN.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns><see langword="true"/> if a matching row was deleted; otherwise <see langword="false"/>.</returns>
    Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Permanently removes all subscription rows for <paramref name="subscriberService"/> and immediately
    /// invalidates the local cache.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The number of subscription rows deleted.</returns>
    Task<int> DeleteSubscriptionsForServiceAsync(
        string schemaName,
        string subscriberService,
        CancellationToken cancellationToken = default);
}
