namespace ServiceBroker.Net.Management;

/// <summary>
/// Metadata for a currently connected <c>ServiceBroker.Net.Client</c> bidirectional gRPC <c>ConsumeStream</c>.
/// </summary>
public sealed record ConnectedClientStreamDto(
    string StreamId,
    string ClientInstanceId,
    string ApplicationName,
    string EndpointName,
    int InitialCredits,
    int ReceiveBatchSize,
    DateTimeOffset ConnectedAtUtc);
