using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Exception thrown when creating a manual recurring CRON schedule whose key already exists.
/// </summary>
public sealed class RecurringScheduleAlreadyExistsException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RecurringScheduleAlreadyExistsException"/> class.
    /// </summary>
    /// <param name="scheduleKey">The conflicting schedule key.</param>
    /// <param name="existingOrigin">The ownership origin of the already-persisted schedule.</param>
    public RecurringScheduleAlreadyExistsException(string scheduleKey, RecurringScheduleOrigin existingOrigin)
        : base($"Recurring schedule '{scheduleKey}' already exists with origin '{existingOrigin}'.")
    {
        ScheduleKey = scheduleKey;
        ExistingOrigin = existingOrigin;
    }

    /// <summary>Gets the conflicting schedule key.</summary>
    public string ScheduleKey { get; }

    /// <summary>Gets the ownership origin of the already-persisted schedule.</summary>
    public RecurringScheduleOrigin ExistingOrigin { get; }
}
