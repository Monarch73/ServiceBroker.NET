using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Represents a single resolved SQL Service Broker <c>SEND</c> operation ready for canonical lock ordering.
/// </summary>
internal readonly record struct CanonicalDialogSend(
    string TargetServiceUri,
    int SlotIndex,
    string MessageTypeUri,
    ReadOnlyMemory<byte> PayloadBytes,
    string? ContractUri,
    int OriginalSequence,
    Action? OnSent = null,
    ReceivedBrokerMessage? OwnerMessage = null,
    bool SkipIfEndpointNotFound = false,
    Action<EndpointNotFoundException>? OnSkippedMissingEndpoint = null,
    string? FallbackTargetServiceUri = null,
    Action<EndpointNotFoundException>? OnFallbackUsed = null);
