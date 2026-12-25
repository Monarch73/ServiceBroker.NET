namespace ServiceBroker.Net.Service.Broker;

internal sealed record DeliveryNackPayload(
    string DeliveryId,
    DeliveryNackAction Action,
    string ExceptionType,
    string FaultMessage,
    string FaultErrorCode,
    int DelaySeconds,
    int RetryAttempts,
    int DeadLetterReason,
    string StackTrace,
    string ClientHostName,
    IReadOnlyList<DownstreamPublishItem>? FaultPublishes = null);
