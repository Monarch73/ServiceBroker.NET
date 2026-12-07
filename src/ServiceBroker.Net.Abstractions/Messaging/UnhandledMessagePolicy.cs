namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Policy governing incoming messages whose logical message type has no registered consumer on an endpoint (<c>FR-015</c>).
/// </summary>
public enum UnhandledMessagePolicy
{
    /// <summary>Route the unhandled message to the endpoint's native Dead-Letter Queue (default).</summary>
    MoveToDeadLetter = 0,

    /// <summary>Log a warning and discard the message cleanly.</summary>
    LogAndDiscard = 1,

    /// <summary>Silently discard the message cleanly.</summary>
    Discard = 2,
}
