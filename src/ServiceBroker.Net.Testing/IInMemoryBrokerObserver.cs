using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

internal interface IInMemoryBrokerObserver
{
    void OnSent(in InMemorySentObservation observation);

    void OnPublished(
        OutgoingTransportMessage message,
        MessageEnvelope? envelope,
        int subscriberCount,
        bool fromConsumerAck);

    void OnScheduled(
        ScheduledTransportMessage message,
        MessageEnvelope? envelope,
        bool fromConsumerAck);

    void OnDeadLettered(DeadLetterEnvelope deadLetterEnvelope, MessageEnvelope? enrichedEnvelope);

    void OnDeliverySettled(
        string endpointName,
        ReceivedClientDelivery delivery,
        MessageEnvelope? envelope,
        DeliverySettlementRequest settlement);
}
