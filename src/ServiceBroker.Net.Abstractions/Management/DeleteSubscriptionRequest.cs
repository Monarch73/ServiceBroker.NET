namespace ServiceBroker.Net.Management;

/// <summary>
/// Request payload for <c>DELETE /api/v1/subscriptions</c>.
/// </summary>
/// <param name="MessageType">Logical URN of the subscribed message type.</param>
/// <param name="SubscriberService">Service Broker service URI of the subscriber.</param>
/// <param name="BindingKey">Optional binding to delete; <see langword="null"/> targets every binding of the subscriber for the message type.</param>
public sealed record DeleteSubscriptionRequest(
    string MessageType,
    string SubscriberService,
    string? BindingKey = null);
