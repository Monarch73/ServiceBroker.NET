namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Result returned after executing a guarded SQL fault injection action.</summary>
public sealed record FaultInjectionResponse(
    string Action,
    string DatabaseName,
    int AffectedCount,
    string Detail);
