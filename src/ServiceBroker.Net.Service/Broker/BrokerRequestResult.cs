namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Result returned from a dedicated-dialog Service Broker Request/Response exchange (<c>FR-029</c>–<c>FR-031</c>).
/// </summary>
/// <param name="IsFault"><see langword="true"/> when the responder returned a canonical fault reply; otherwise <see langword="false"/>.</param>
/// <param name="EnvelopeJsonUtf8">The raw UTF-8 JSON response or fault envelope bytes.</param>
public sealed record BrokerRequestResult(bool IsFault, ReadOnlyMemory<byte> EnvelopeJsonUtf8);
