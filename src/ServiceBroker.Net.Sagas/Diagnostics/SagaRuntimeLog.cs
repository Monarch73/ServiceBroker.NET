using Microsoft.Extensions.Logging;

namespace ServiceBroker.Net.Sagas.Diagnostics;

/// <summary>
/// Compile-time source-generated structured log methods for the saga runtime (<see cref="SagaLogEventIds"/>).
/// </summary>
internal static partial class SagaRuntimeLog
{
    [LoggerMessage(
        EventId = SagaLogEventIds.SagaCreated,
        Level = LogLevel.Debug,
        Message = "Created saga instance {CorrelationId} for machine {MachineName} on event {EventName}.")]
    public static partial void LogSagaCreated(ILogger logger, string machineName, string eventName, Guid correlationId);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaTransitioned,
        Level = LogLevel.Debug,
        Message = "Transitioned saga {CorrelationId} on machine {MachineName} from {FromState} to {ToState} via {EventName}.")]
    public static partial void LogSagaTransitioned(
        ILogger logger,
        string machineName,
        string eventName,
        Guid correlationId,
        string fromState,
        string toState);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaFinalized,
        Level = LogLevel.Debug,
        Message = "Finalized saga {CorrelationId} on machine {MachineName} (deleted: {Deleted}).")]
    public static partial void LogSagaFinalized(ILogger logger, string machineName, Guid correlationId, bool deleted);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaConcurrencyConflict,
        Level = LogLevel.Warning,
        Message = "Concurrency conflict on saga {CorrelationId} for machine {MachineName} (attempt {Attempt}/{MaxRetries}).")]
    public static partial void LogConcurrencyConflict(
        ILogger logger,
        string machineName,
        Guid? correlationId,
        int attempt,
        int maxRetries);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaInstanceNotFound,
        Level = LogLevel.Debug,
        Message = "Saga instance not found for machine {MachineName} on event {EventName} (correlationId: {CorrelationId}, policy: {Policy}).")]
    public static partial void LogInstanceNotFound(
        ILogger logger,
        string machineName,
        string eventName,
        Guid? correlationId,
        string policy);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaStaleScheduleIgnored,
        Level = LogLevel.Debug,
        Message = "Ignored stale schedule {TokenId} for saga {CorrelationId} on machine {MachineName} (event {EventName}).")]
    public static partial void LogStaleScheduleIgnored(
        ILogger logger,
        string machineName,
        string eventName,
        Guid correlationId,
        Guid tokenId);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaUnhandledEvent,
        Level = LogLevel.Warning,
        Message = "Unhandled event {EventName} for saga {CorrelationId} on machine {MachineName} in state {CurrentState} (behavior: {Behavior}).")]
    public static partial void LogUnhandledEvent(
        ILogger logger,
        string machineName,
        string eventName,
        Guid correlationId,
        string currentState,
        string behavior);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaScheduleCreated,
        Level = LogLevel.Debug,
        Message = "Scheduled {ScheduleName} (token {TokenId}) for saga {CorrelationId} on machine {MachineName} with delay {DelayMs}ms.")]
    public static partial void LogScheduleCreated(
        ILogger logger,
        string machineName,
        string scheduleName,
        Guid correlationId,
        Guid tokenId,
        double delayMs);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaScheduleCancelled,
        Level = LogLevel.Debug,
        Message = "Cancelled schedule {ScheduleName} (token {TokenId}) for saga {CorrelationId} on machine {MachineName}.")]
    public static partial void LogScheduleCancelled(
        ILogger logger,
        string machineName,
        string scheduleName,
        Guid correlationId,
        Guid tokenId);

    [LoggerMessage(
        EventId = SagaLogEventIds.SagaActivityFailed,
        Level = LogLevel.Error,
        Message = "Activity failed for saga {CorrelationId} on machine {MachineName} handling event {EventName} in state {CurrentState}.")]
    public static partial void LogActivityFailed(
        ILogger logger,
        string machineName,
        string eventName,
        Guid correlationId,
        string currentState,
        Exception exception);
}
