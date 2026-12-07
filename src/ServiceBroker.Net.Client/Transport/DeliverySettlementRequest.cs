using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Client settlement instruction returned to <c>ServiceBroker.Net.Service</c> for a streamed delivery.
/// </summary>
internal sealed record DeliverySettlementRequest(
    string DeliveryId,
    bool IsAck,
    IReadOnlyList<OutgoingTransportMessage>? DownstreamSends = null,
    IReadOnlyList<OutgoingTransportMessage>? DownstreamPublishes = null,
    ReadOnlyMemory<byte>? ResponseEnvelopeBytes = null,
    ClientNackAction NackAction = ClientNackAction.Unspecified,
    DeadLetterReason? DeadLetterReason = null,
    string? ExceptionType = null,
    string? FaultMessage = null,
    string? StackTrace = null,
    int RetryAttempts = 0,
    string? FaultErrorCode = null,
    int DelaySeconds = 0);
