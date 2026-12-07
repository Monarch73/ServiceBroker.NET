namespace ServiceBroker.Net.Management;

/// <summary>
/// Request payload for <c>DELETE /api/v1/subscriptions</c>.
/// </summary>
public sealed record DeleteSubscriptionRequest(
    string MessageType,
    string SubscriberService);
