namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Distinguishes point-to-point scheduled sends from multicast scheduled publishes on the client transport boundary.
/// </summary>
internal enum ScheduledTransportOperationKind
{
    Send = 1,
    Publish = 2,
}
