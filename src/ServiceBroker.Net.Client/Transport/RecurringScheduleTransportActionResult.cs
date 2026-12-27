namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Transport result returned by recurring CRON schedule pause or resume operations.
/// </summary>
internal sealed record RecurringScheduleTransportActionResult(
    bool Found,
    bool IsPaused,
    DateTimeOffset? NextFireTimeUtc,
    bool Changed);
