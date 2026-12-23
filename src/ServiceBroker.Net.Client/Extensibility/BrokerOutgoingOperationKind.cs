namespace ServiceBroker.Net.Client.Extensibility;

/// <summary>
/// Specifies the outgoing messaging operation represented by a <see cref="PreparedOutgoingEnvelope"/>.
/// </summary>
public enum BrokerOutgoingOperationKind
{
    /// <summary>
    /// Point-to-point send to a named destination endpoint.
    /// </summary>
    Send = 1,

    /// <summary>
    /// Publish-subscribe event broadcast to all active subscribers.
    /// </summary>
    Publish = 2,
}
