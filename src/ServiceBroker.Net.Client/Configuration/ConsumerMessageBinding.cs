using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed record ConsumerMessageBinding(
    Type ConsumerType,
    Type MessageType,
    string MessageTypeUrn,
    BatchOptions? BatchOptions = null)
{
    public bool IsBatch => BatchOptions is not null;

    public Type? BatchMessageType => IsBatch ? MessageType : null;
}
