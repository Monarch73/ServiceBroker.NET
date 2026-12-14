namespace ServiceBroker.Net.Service.Broker;

internal sealed record DeliveredBrokerMessage(
    string DeliveryId,
    Guid ConversationHandle,
    Guid ConversationGroupId,
    long MessageSequenceNumber,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    string ServiceName,
    string ContractName,
    int RetryAttempt,
    int RedeliveryAttempt,
    DateTimeOffset LeaseExpiresAt,
    bool ExpectsResponse);
