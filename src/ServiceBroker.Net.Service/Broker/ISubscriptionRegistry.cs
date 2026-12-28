using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Abstraction over the durable Publish/Subscribe registry supporting cached polymorphic subscriber lookup,
/// startup upserts, and management inspection/deletion.
/// </summary>
public interface ISubscriptionRegistry
{
    /// <summary>
    /// Validates that every binding of <paramref name="subscriberServiceUri"/> fits within persistence key limits.
    /// </summary>
    /// <param name="subscriberServiceUri">The subscriber Service Broker service URI.</param>
    /// <param name="bindings">The bindings to validate.</param>
    void ValidateBindingsForService(
        string subscriberServiceUri,
        IReadOnlyList<SubscriptionBinding> bindings);

    /// <summary>
    /// Replaces the bindings of <paramref name="endpointName"/> for every message type in <paramref name="bindings"/>
    /// and invalidates the local cache immediately.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="subscriberServiceUri">The subscriber Service Broker service URI.</param>
    /// <param name="endpointName">The logical subscriber endpoint name.</param>
    /// <param name="bindings">The complete set of bindings per listed message type.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task UpsertSubscriptionBindingsAsync(
        string schemaName,
        string subscriberServiceUri,
        string endpointName,
        IReadOnlyList<SubscriptionBinding> bindings,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Resolves all unique subscriber service URIs whose bindings match a message.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="messageTypes">The message type URNs to resolve subscribers for.</param>
    /// <param name="getRoutingContext">
    /// Returns the routing key and headers of the message. Called at most once, and only when a filtered binding has
    /// to be evaluated.
    /// </param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The deduplicated list of subscriber Service Broker service URIs.</returns>
    Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
        string schemaName,
        IReadOnlyList<string> messageTypes,
        Func<MessageRoutingContext> getRoutingContext,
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
    /// Permanently removes one binding, or every binding of the subscriber for the message type, and invalidates the
    /// local cache.
    /// </summary>
    /// <param name="schemaName">The database schema name.</param>
    /// <param name="messageType">The subscribed logical message type URN.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="bindingKey">The binding to delete, or <see langword="null"/> for all bindings.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns><see langword="true"/> if at least one row was deleted; otherwise <see langword="false"/>.</returns>
    Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        string? bindingKey = null,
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
