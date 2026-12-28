using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Row from durable <c>[sb].[Subscriptions]</c> registry (<c>FR-026</c>, <c>FR-049</c>).
/// </summary>
/// <param name="MessageType">Logical URN of the subscribed message type.</param>
/// <param name="SubscriberService">Service Broker service URI of the subscriber.</param>
/// <param name="EndpointName">Logical receive endpoint name.</param>
/// <param name="RegisteredAtUtc">UTC timestamp when the subscription was first registered.</param>
/// <param name="LastSeenAtUtc">UTC timestamp of the most recent registration.</param>
/// <param name="BindingKey">Deterministic binding key; empty for an unfiltered binding.</param>
/// <param name="RoutingKeyPattern">Optional topic pattern; <see langword="null"/> matches any routing key.</param>
/// <param name="HeaderFilters">Optional exact-value header filters.</param>
/// <param name="MatchAllHeaders"><see langword="true"/> when every header filter must match; <see langword="false"/> when one is enough.</param>
public sealed record SubscriptionDto(
    string MessageType,
    string SubscriberService,
    string EndpointName,
    DateTimeOffset RegisteredAtUtc,
    DateTimeOffset LastSeenAtUtc,
    string BindingKey = SubscriptionBindingKey.Unfiltered,
    string? RoutingKeyPattern = null,
    IReadOnlyDictionary<string, string>? HeaderFilters = null,
    bool MatchAllHeaders = true);
