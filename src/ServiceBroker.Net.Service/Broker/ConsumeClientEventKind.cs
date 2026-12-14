namespace ServiceBroker.Net.Service.Broker;

internal enum ConsumeClientEventKind
{
    Credits = 1,
    Ack = 2,
    Nack = 3,
    Heartbeat = 4,
    Drain = 5,
}
