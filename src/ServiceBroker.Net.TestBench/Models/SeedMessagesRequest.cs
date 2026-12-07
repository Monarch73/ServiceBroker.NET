namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Request payload for seeding messages via TestBench REST/MCP (<c>FR-050</c>).</summary>
public sealed record SeedMessagesRequest(
    string Mode = "send",
    string? EndpointName = null,
    int Count = 1,
    string KeyPrefix = "tb",
    string Payload = "test-payload",
    string? PartitionKey = null,
    int TimeoutSeconds = 15,
    int? TimeToLiveMs = null);
