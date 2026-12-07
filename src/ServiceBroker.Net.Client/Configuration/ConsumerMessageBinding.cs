namespace ServiceBroker.Net.Client.Configuration;

internal sealed record ConsumerMessageBinding(Type ConsumerType, Type MessageType, string MessageTypeUrn);
