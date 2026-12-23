using Microsoft.Extensions.Logging;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal static partial class OutboxRuntimeLog
{
    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Warning,
        Message = "Outbox delivery failed for {DbContextType} chunk ({MessageCount} message(s), operation {OperationKind}); retrying at {NextAttemptAtUtc}. Error ({ExceptionType}): {SanitizedError}")]
    public static partial void DeliveryChunkFailed(
        ILogger logger,
        string dbContextType,
        int messageCount,
        string operationKind,
        DateTimeOffset nextAttemptAtUtc,
        string exceptionType,
        string sanitizedError);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Warning,
        Message = "Failed to release {MessageCount} outbox lock(s) for {DbContextType} during shutdown. Error ({ExceptionType}): {SanitizedError}")]
    public static partial void ShutdownLockReleaseFailed(
        ILogger logger,
        string dbContextType,
        int messageCount,
        string exceptionType,
        string sanitizedError);

    [LoggerMessage(
        EventId = 3,
        Level = LogLevel.Error,
        Message = "Unexpected error in outbox delivery loop for {DbContextType}. Error ({ExceptionType}): {SanitizedError}")]
    public static partial void DeliveryLoopError(
        ILogger logger,
        string dbContextType,
        string exceptionType,
        string sanitizedError);

    [LoggerMessage(
        EventId = 4,
        Level = LogLevel.Error,
        Message = "Unexpected error in inbox/outbox cleanup loop for {DbContextType}. Error ({ExceptionType}): {SanitizedError}")]
    public static partial void CleanupLoopError(
        ILogger logger,
        string dbContextType,
        string exceptionType,
        string sanitizedError);

    [LoggerMessage(
        EventId = 5,
        Level = LogLevel.Debug,
        Message = "Inbox duplicate skipped for message {MessageId} on endpoint {EndpointName} ({DbContextType}).")]
    public static partial void InboxDuplicateSkipped(
        ILogger logger,
        Guid messageId,
        string endpointName,
        string dbContextType);

    [LoggerMessage(
        EventId = 6,
        Level = LogLevel.Debug,
        Message = "Cleanup sweep for {DbContextType} purged {InboxPurgedCount} inbox row(s) and {OutboxPurgedCount} outbox row(s).")]
    public static partial void CleanupSweepCompleted(
        ILogger logger,
        string dbContextType,
        int inboxPurgedCount,
        int outboxPurgedCount);

    [LoggerMessage(
        EventId = 7,
        Level = LogLevel.Warning,
        Message = "Failed to roll back inbox transaction for {DbContextType} during error handling.")]
    public static partial void InboxRollbackFailed(
        ILogger logger,
        string dbContextType,
        Exception exception);
}
