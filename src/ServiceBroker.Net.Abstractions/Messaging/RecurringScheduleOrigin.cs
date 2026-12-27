namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Identifies the ownership origin of a recurring CRON schedule.
/// </summary>
public enum RecurringScheduleOrigin
{
    /// <summary>
    /// Created and owned by versioned application code via gRPC (<see cref="IRecurringMessageScheduler"/>);
    /// immutable to definition edits from the Management API and Monitoring WebUI.
    /// </summary>
    Grpc = 0,

    /// <summary>
    /// Created manually via the Management API or Monitoring WebUI; editable there and protected against
    /// accidental overwrite by gRPC upserts.
    /// </summary>
    Manual = 1,
}
