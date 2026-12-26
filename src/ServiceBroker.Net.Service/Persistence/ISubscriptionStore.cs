using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for durable Publish/Subscribe registration rows (<c>[sb].[Subscriptions]</c>;
/// <c>FR-026</c>, <c>FR-049</c>, <c>ADR-007</c>).
/// </summary>
public interface ISubscriptionStore
{
    /// <summary>
    /// Autonomously upserts all <paramref name="messageTypes"/> for <paramref name="subscriberService"/> and <paramref name="endpointName"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="endpointName">The logical endpoint name.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="messageTypes">The distinct logical message type URNs.</param>
    /// <param name="nowUtc">The UTC timestamp recorded for registration/last-seen tracking.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task UpsertSubscriptionsAsync(
        string schemaName,
        string endpointName,
        string subscriberService,
        IReadOnlyList<string> messageTypes,
        DateTime nowUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Lists all durable subscription rows ordered deterministically.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>All persisted subscription DTOs.</returns>
    Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
        string schemaName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously deletes a single subscription row matching <paramref name="messageType"/> and <paramref name="subscriberService"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="messageType">The logical message type URN.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if a row was deleted; otherwise <see langword="false"/>.</returns>
    Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously deletes all subscription rows belonging to <paramref name="subscriberService"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The number of subscription rows deleted.</returns>
    Task<int> DeleteSubscriptionsForServiceAsync(
        string schemaName,
        string subscriberService,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously loads all <c>(MessageType, SubscriberService)</c> pairs from <c>[sb].[Subscriptions]</c>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The list of <c>(MessageType, SubscriberService)</c> pairs.</returns>
    Task<IReadOnlyList<(string MessageType, string SubscriberService)>> LoadSubscriptionIndexAsync(
        string schemaName,
        CancellationToken cancellationToken = default);
}
