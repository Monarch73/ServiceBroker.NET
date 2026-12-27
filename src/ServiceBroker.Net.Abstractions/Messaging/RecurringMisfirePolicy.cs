namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Controls how the broker reacts when a recurring CRON schedule fires later than its configured misfire grace period.
/// </summary>
public enum RecurringMisfirePolicy
{
    /// <summary>
    /// Skip occurrences missed beyond the misfire grace period and advance to the next future tick.
    /// </summary>
    SkipMissed = 0,

    /// <summary>
    /// Fire a single catch-up occurrence immediately when missed beyond the grace period, then advance to the next future tick.
    /// </summary>
    FireOnceIfMissed = 1,
}
