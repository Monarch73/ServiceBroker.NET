namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Policy governing incoming messages whose <c>ExpiresAt</c> UTC timestamp has elapsed (<c>FR-044</c>).
/// </summary>
public enum ExpiredMessagePolicy
{
    /// <summary>Discard expired messages cleanly (default).</summary>
    Discard = 0,

    /// <summary>Route expired messages to the endpoint's native Dead-Letter Queue.</summary>
    MoveToDeadLetter = 1,
}
