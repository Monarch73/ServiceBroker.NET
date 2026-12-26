namespace ServiceBroker.Aspire.PublisherApi;

/// <summary>
/// HTTP request payload accepted by <c>POST /orders</c>.
/// </summary>
public sealed record CreateOrderRequest(string OrderId, decimal TotalAmount);
