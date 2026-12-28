using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Routing-relevant projection of one <c>[sb].[Subscriptions]</c> row.
/// </summary>
/// <param name="MessageType">Logical URN of the subscribed message type.</param>
/// <param name="SubscriberService">Service Broker service URI of the subscriber.</param>
/// <param name="BindingKey">Deterministic binding key; empty for an unfiltered binding.</param>
/// <param name="RoutingKeyPattern">Topic pattern, or <see langword="null"/> when any routing key matches.</param>
/// <param name="HeaderFilters">Deserialized exact-value header filters, or <see langword="null"/> when there are none.</param>
/// <param name="HeaderMatchMode">How multiple header filters are combined.</param>
/// <param name="CorruptionException">Deserialization failure captured while loading the row, if any.</param>
public sealed record SubscriptionIndexEntry(
    string MessageType,
    string SubscriberService,
    string BindingKey,
    string? RoutingKeyPattern,
    IReadOnlyDictionary<string, string>? HeaderFilters,
    HeaderMatchMode HeaderMatchMode,
    Exception? CorruptionException = null);
