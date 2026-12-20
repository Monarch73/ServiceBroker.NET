using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryQueuedDelivery
{
    public required string DeliveryId { get; init; }

    public required ReadOnlyMemory<byte> EnvelopeJsonUtf8 { get; init; }

    public string? PartitionKey { get; init; }

    public Guid ConversationGroupId { get; init; }

    public Guid ConversationHandle { get; init; }

    public long MessageSequenceNumber { get; init; }

    public required string ServiceName { get; init; }

    public required string ContractName { get; init; }

    public int RedeliveryAttempt { get; init; }

    public bool ExpectsResponse { get; init; }

    public InMemoryPendingRequest? PendingRequest { get; init; }

    public int AbandonCount { get; set; }

    public DateTimeOffset LeaseExpiresAt { get; set; }

    public ReceivedClientDelivery ToReceivedClientDelivery()
    {
        var receiveInfo = new ServiceBrokerReceiveInfo(
            DeliveryId: DeliveryId,
            ConversationGroupId: ConversationGroupId,
            ConversationHandle: ConversationHandle,
            MessageSequenceNumber: MessageSequenceNumber,
            ServiceName: ServiceName,
            ContractName: ContractName,
            RetryAttempt: 0,
            RedeliveryAttempt: RedeliveryAttempt,
            LeaseExpiresAt: LeaseExpiresAt);

        return new ReceivedClientDelivery(
            DeliveryId: DeliveryId,
            EnvelopeJsonUtf8: EnvelopeJsonUtf8,
            BrokerInfo: receiveInfo,
            ExpectsResponse: ExpectsResponse);
    }
}
