using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Internal extension of <see cref="ISubscriptionRegistry"/> allowing <see cref="MulticastPublishEndpoint"/>
/// to fall back onto the caller's active SQL transaction when acquiring a second pooled connection fails.
/// </summary>
internal interface ITransactionAwareSubscriptionRegistry
{
    /// <summary>
    /// Resolves matching subscriber service URIs, falling back to <paramref name="fallbackTransaction"/>
    /// if refreshing the cache on an autonomous connection fails transiently.
    /// </summary>
    Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
        string schemaName,
        IReadOnlyList<string> messageTypes,
        Func<MessageRoutingContext> getRoutingContext,
        IBrokerTransactionContext fallbackTransaction,
        CancellationToken cancellationToken = default);
}
