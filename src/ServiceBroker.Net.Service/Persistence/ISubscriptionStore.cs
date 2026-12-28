using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for durable Publish/Subscribe registration rows (<c>[sb].[Subscriptions]</c>;
/// <c>FR-026</c>, <c>FR-049</c>, <c>ADR-007</c>).
/// </summary>
public interface ISubscriptionStore
{
    /// <summary>
    /// Autonomously replaces the bindings of <paramref name="subscriberService"/> for every message type in
    /// <paramref name="bindings"/> in one transaction. Bindings of other message types and endpoints are not touched.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="endpointName">The logical endpoint name.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="bindings">The complete set of bindings per listed message type.</param>
    /// <param name="nowUtc">The UTC timestamp recorded for registration/last-seen tracking.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>Any message types whose previous filtered bindings were replaced by unfiltered bindings.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown before any write when a binding exceeds the SQL Server index key size.</exception>
    Task<IReadOnlyList<ReplacedBindingCount>> UpsertSubscriptionBindingsAsync(
        string schemaName,
        string endpointName,
        string subscriberService,
        IReadOnlyList<SubscriptionBinding> bindings,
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
    /// Autonomously deletes the bindings matching <paramref name="messageType"/> and <paramref name="subscriberService"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="messageType">The logical message type URN.</param>
    /// <param name="subscriberService">The subscriber Service Broker service URI.</param>
    /// <param name="bindingKey">Optional binding key; <see langword="null"/> deletes every binding of the subscriber for the message type.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if at least one row was deleted; otherwise <see langword="false"/>.</returns>
    Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        string? bindingKey = null,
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
    /// Autonomously loads the routing-relevant columns of all rows in <c>[sb].[Subscriptions]</c>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>One entry per persisted binding.</returns>
    Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexAsync(
        string schemaName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Loads the routing-relevant columns of all rows in <c>[sb].[Subscriptions]</c> using the caller's active transaction,
    /// releasing the shared registration lock immediately after the read.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>One entry per persisted binding.</returns>
    Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexOnTransactionAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        CancellationToken cancellationToken = default);
}
