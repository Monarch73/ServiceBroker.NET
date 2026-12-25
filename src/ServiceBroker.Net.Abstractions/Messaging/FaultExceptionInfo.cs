namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Sanitized exception metadata captured inside a <see cref="Fault"/> event.
/// </summary>
/// <param name="ExceptionType">CLR full name of the exception type.</param>
/// <param name="Message">Secret-scrubbed exception message (truncated to the broker maximum).</param>
/// <param name="StackTrace">Optional secret-scrubbed stack trace when explicitly enabled by client options.</param>
/// <param name="Source">Optional exception source identifier.</param>
public sealed record FaultExceptionInfo(
    string ExceptionType,
    string Message,
    string? StackTrace = null,
    string? Source = null);
