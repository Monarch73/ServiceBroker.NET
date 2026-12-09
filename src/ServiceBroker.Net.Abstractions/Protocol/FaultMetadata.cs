namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Sanitized fault diagnostic metadata attached to dead-lettered messages (<c>SPEC-05</c>).
/// </summary>
/// <param name="ExceptionType">Full exception type name.</param>
/// <param name="Message">Sanitized exception message (truncated to 2048 chars).</param>
/// <param name="StackTrace">Optional stack trace (omitted by default in production).</param>
/// <param name="RetryAttempts">Immediate retry attempts executed.</param>
/// <param name="RedeliveryAttempts">Delayed redelivery attempts executed.</param>
/// <param name="HostName">Host or container name where the fault occurred.</param>
public sealed record FaultMetadata(
    string ExceptionType,
    string Message,
    string? StackTrace,
    int RetryAttempts,
    int RedeliveryAttempts,
    string HostName)
{
    /// <summary>
    /// Maximum character length for sanitized fault messages.
    /// </summary>
    public const int MaxFaultMessageLength = 2_048;
}
