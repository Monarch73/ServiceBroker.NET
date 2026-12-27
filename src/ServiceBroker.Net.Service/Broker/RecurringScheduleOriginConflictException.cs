using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Exception thrown when an operation attempts to modify a recurring CRON schedule owned by a different origin
/// (for example, gRPC upsert targeting a <see cref="RecurringScheduleOrigin.Manual"/> schedule or manual update targeting a <see cref="RecurringScheduleOrigin.Grpc"/> schedule).
/// </summary>
public sealed class RecurringScheduleOriginConflictException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RecurringScheduleOriginConflictException"/> class.
    /// </summary>
    /// <param name="scheduleKey">The target schedule key.</param>
    /// <param name="existingOrigin">The persisted origin owning the schedule.</param>
    /// <param name="attemptedOrigin">The caller origin attempting to mutate the schedule.</param>
    public RecurringScheduleOriginConflictException(
        string scheduleKey,
        RecurringScheduleOrigin existingOrigin,
        RecurringScheduleOrigin attemptedOrigin)
        : base($"Recurring schedule '{scheduleKey}' is owned by origin '{existingOrigin}' and cannot be modified by origin '{attemptedOrigin}'.")
    {
        ScheduleKey = scheduleKey;
        ExistingOrigin = existingOrigin;
        AttemptedOrigin = attemptedOrigin;
    }

    /// <summary>Gets the target schedule key.</summary>
    public string ScheduleKey { get; }

    /// <summary>Gets the persisted origin owning the schedule.</summary>
    public RecurringScheduleOrigin ExistingOrigin { get; }

    /// <summary>Gets the caller origin attempting to mutate the schedule.</summary>
    public RecurringScheduleOrigin AttemptedOrigin { get; }
}
