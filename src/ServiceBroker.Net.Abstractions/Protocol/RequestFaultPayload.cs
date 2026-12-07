namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Canonical fault payload returned over Request/Response dialogs when a responder fails terminally (<c>SPEC-05</c> Section 5.2).
/// </summary>
/// <param name="RequestMessageId">The originating request message identifier.</param>
/// <param name="FaultedAt">UTC timestamp of the terminal fault.</param>
/// <param name="ExceptionType">Remote exception type name.</param>
/// <param name="Message">Sanitized remote error message.</param>
/// <param name="ErrorCode">Optional domain error code.</param>
[MessageType("urn:message:servicebroker.net:request-fault:v1")]
public sealed record RequestFaultPayload(
    Guid RequestMessageId,
    DateTimeOffset FaultedAt,
    string ExceptionType,
    string Message,
    string? ErrorCode = null);
