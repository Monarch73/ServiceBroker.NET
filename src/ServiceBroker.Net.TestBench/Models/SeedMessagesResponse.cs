namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Result payload returned after seeding messages via TestBench.</summary>
public sealed record SeedMessagesResponse(
    string Mode,
    int SeededCount,
    string? EndpointName,
    TestBenchResponse? RequestResponse,
    string? FaultDetail);
