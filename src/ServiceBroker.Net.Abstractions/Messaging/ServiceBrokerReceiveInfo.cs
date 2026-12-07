namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Native SQL Server Service Broker queue and broker-held delivery metadata for a received message.
/// </summary>
public sealed record ServiceBrokerReceiveInfo(
    string DeliveryId,
    Guid ConversationGroupId,
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string ServiceName,
    string ContractName,
    int RetryAttempt,
    int RedeliveryAttempt,
    DateTimeOffset LeaseExpiresAt);
