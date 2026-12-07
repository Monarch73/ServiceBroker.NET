namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Request payload for guarded SQL fault injection (<c>FR-050</c>, <c>NFR-022</c>).</summary>
public sealed record FaultInjectionRequest(
    string? EndpointName = null,
    string? QueueName = null);
