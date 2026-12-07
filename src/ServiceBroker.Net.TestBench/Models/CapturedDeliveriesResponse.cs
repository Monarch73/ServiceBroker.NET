namespace ServiceBroker.Net.TestBench.Models;

/// <summary>List of captured deliveries for an endpoint.</summary>
public sealed record CapturedDeliveriesResponse(
    string EndpointName,
    int Count,
    IReadOnlyList<CapturedDeliveryDto> Deliveries);
