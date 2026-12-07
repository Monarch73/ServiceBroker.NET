namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Categorizes why a message was routed to a native Service Broker Dead-Letter Queue (<c>SPEC-08</c>).
/// </summary>
public enum DeadLetterReason
{
    /// <summary>All immediate and delayed retry attempts were exhausted.</summary>
    RetryExhausted = 1,

    /// <summary>The consumer threw a non-retryable exception matched by <c>Ignore&lt;T&gt;</c> or a <c>None</c> policy.</summary>
    NonRetryableException = 2,

    /// <summary>The raw bytes or JSON envelope could not be deserialized.</summary>
    DeserializationFailed = 3,

    /// <summary>No consumer was registered for the message's logical type on the receiving endpoint.</summary>
    UnhandledMessageType = 4,

    /// <summary>The message expired (<c>ExpiresAt &lt; UtcNow</c>) before consumption.</summary>
    MessageExpired = 5,

    /// <summary>The message triggered repeated rollbacks or client crashes and was quarantined by <c>PoisonMessageGuard</c>.</summary>
    PoisonMessageQuarantined = 6,
}
