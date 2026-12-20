using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

internal readonly record struct InMemorySentObservation(
    OutgoingTransportMessage Message,
    MessageEnvelope? Envelope,
    bool IsBatch,
    bool IsRequest,
    bool FromConsumerAck);
