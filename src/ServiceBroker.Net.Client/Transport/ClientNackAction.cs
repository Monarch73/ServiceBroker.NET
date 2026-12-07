namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Client-side NACK action mapped 1-to-1 to <c>servicebroker.v1.NackAction</c> on the wire.
/// </summary>
internal enum ClientNackAction
{
    Unspecified = 0,
    DelayedRedelivery = 1,
    DeadLetter = 2,
    RequestFault = 3,
    Discard = 4,
}
