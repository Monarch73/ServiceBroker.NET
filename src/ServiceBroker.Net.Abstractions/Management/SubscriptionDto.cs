namespace ServiceBroker.Net.Management;

/// <summary>
/// Row from durable <c>[sb].[Subscriptions]</c> registry (<c>FR-026</c>, <c>FR-049</c>).
/// </summary>
public sealed record SubscriptionDto(
    string MessageType,
    string SubscriberService,
    string EndpointName,
    DateTimeOffset RegisteredAtUtc,
    DateTimeOffset LastSeenAtUtc);
