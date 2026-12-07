namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Request payload for configuring a dynamic controllable consumer inside TestBench.</summary>
public sealed record ConfigureConsumerRequest(
    string EndpointName,
    string Behavior = "succeed",
    int FailCount = 0,
    int DelayMs = 0,
    int ConcurrencyLimit = 2,
    int ImmediateRetryLimit = 0,
    int DelayedRetrySeconds = 0,
    bool SubscribeToEvents = true,
    string ResponsePrefix = "ok:",
    bool ClearCaptured = false);
