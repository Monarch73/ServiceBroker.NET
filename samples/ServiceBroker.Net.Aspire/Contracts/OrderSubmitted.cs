using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Aspire.Contracts;

/// <summary>
/// Event published when a customer order is accepted by the Publisher API.
/// </summary>
[MessageType("urn:message:aspire-demo:order-submitted:v1")]
public sealed record OrderSubmitted(string OrderId, decimal TotalAmount, DateTimeOffset SubmittedAtUtc);
