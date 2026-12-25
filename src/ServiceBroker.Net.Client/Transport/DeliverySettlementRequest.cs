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
    IReadOnlyList<ScheduledTransportMessage>? DownstreamSchedules = null,
    ClientNackAction NackAction = ClientNackAction.Unspecified,
    DeadLetterReason? DeadLetterReason = null,
    string? ExceptionType = null,
    string? FaultMessage = null,
    string? StackTrace = null,
    int RetryAttempts = 0,
    string? FaultErrorCode = null,
    int DelaySeconds = 0,
    IReadOnlyList<OutgoingTransportMessage>? FaultPublishes = null)
{
    public static DeliverySettlementRequest Ack(
        string deliveryId,
        IReadOnlyList<OutgoingTransportMessage>? downstreamSends = null,
        IReadOnlyList<OutgoingTransportMessage>? downstreamPublishes = null,
        ReadOnlyMemory<byte>? responseEnvelopeBytes = null,
        IReadOnlyList<ScheduledTransportMessage>? downstreamSchedules = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        return new DeliverySettlementRequest(
            deliveryId,
            IsAck: true,
            DownstreamSends: downstreamSends,
            DownstreamPublishes: downstreamPublishes,
            ResponseEnvelopeBytes: responseEnvelopeBytes,
            DownstreamSchedules: downstreamSchedules);
    }

    public static DeliverySettlementRequest Discard(string deliveryId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        return new DeliverySettlementRequest(
            deliveryId,
            IsAck: false,
            NackAction: ClientNackAction.Discard);
    }

    public static DeliverySettlementRequest DelayedRedelivery(
        string deliveryId,
        int delaySeconds,
        string? exceptionType = null,
        string? faultMessage = null,
        int retryAttempts = 0)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        return new DeliverySettlementRequest(
            deliveryId,
            IsAck: false,
            NackAction: ClientNackAction.DelayedRedelivery,
            ExceptionType: exceptionType,
            FaultMessage: faultMessage,
            RetryAttempts: retryAttempts,
            DelaySeconds: delaySeconds);
    }

    public static DeliverySettlementRequest DeadLetter(
        string deliveryId,
        DeadLetterReason reason,
        string? exceptionType = null,
        string? faultMessage = null,
        string? stackTrace = null,
        int retryAttempts = 0,
        IReadOnlyList<OutgoingTransportMessage>? faultPublishes = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        return new DeliverySettlementRequest(
            deliveryId,
            IsAck: false,
            NackAction: ClientNackAction.DeadLetter,
            DeadLetterReason: reason,
            ExceptionType: exceptionType,
            FaultMessage: faultMessage,
            StackTrace: stackTrace,
            RetryAttempts: retryAttempts,
            FaultPublishes: faultPublishes);
    }

    public static DeliverySettlementRequest RequestFault(
        string deliveryId,
        string? exceptionType = null,
        string? faultMessage = null,
        string? stackTrace = null,
        int retryAttempts = 0,
        string? faultErrorCode = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        return new DeliverySettlementRequest(
            deliveryId,
            IsAck: false,
            NackAction: ClientNackAction.RequestFault,
            ExceptionType: exceptionType,
            FaultMessage: faultMessage,
            StackTrace: stackTrace,
            RetryAttempts: retryAttempts,
            FaultErrorCode: faultErrorCode);
    }
}
