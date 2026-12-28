using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed record PendingSubscriptionBinding(
    Type MessageType,
    string? RoutingKeyPattern,
    IReadOnlyDictionary<string, string>? HeaderFilters,
    HeaderMatchMode HeaderMatchMode);
