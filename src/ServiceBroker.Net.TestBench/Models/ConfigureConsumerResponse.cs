namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Response returned after configuring or updating a dynamic TestBench consumer.</summary>
public sealed record ConfigureConsumerResponse(
    string EndpointName,
    string Behavior,
    bool IsRunning);
