namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Aggregate counts of persisted recurring CRON schedules.
/// </summary>
/// <param name="TotalCount">Total number of recurring schedule rows.</param>
/// <param name="ActiveCount">Number of active (unpaused) recurring schedules.</param>
/// <param name="PausedCount">Number of paused recurring schedules.</param>
public sealed record RecurringScheduleCounts(long TotalCount, long ActiveCount, long PausedCount);
