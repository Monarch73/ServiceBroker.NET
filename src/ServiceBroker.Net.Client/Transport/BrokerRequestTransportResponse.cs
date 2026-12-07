namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Raw response returned from a gRPC <c>BrokerService.Request</c> invocation.
/// </summary>
internal sealed record BrokerRequestTransportResponse(bool IsFault, ReadOnlyMemory<byte> EnvelopeJsonUtf8);
