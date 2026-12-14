namespace ServiceBroker.Net.Service.Broker;

internal enum SettlementKind
{
    Ack,
    Nack,
    Abandoned,
    LeaseExpired,
}
