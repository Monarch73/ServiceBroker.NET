namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Kind of frame surfaced by <see cref="IBrokerConsumeStream.ReadEventsAsync"/>.
/// </summary>
internal enum ConsumeServerEventKind
{
    Delivery = 0,
    ServerDraining = 1,
    LeaseExtended = 2,
}
