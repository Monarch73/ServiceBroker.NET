namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Specifies the outgoing messaging operation persisted in an outbox record.
/// </summary>
public enum OutboxOperationKind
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
