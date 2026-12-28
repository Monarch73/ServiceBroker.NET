namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Optional configuration for recurring CRON schedule registration via <see cref="IRecurringMessageScheduler"/>.
/// </summary>
public sealed class RecurringScheduleOptions
{
    /// <summary>
    /// Default timezone identifier used when <see cref="TimeZoneId"/> is not overridden (<c>"UTC"</c>).
    /// </summary>
    public const string DefaultTimeZoneId = "UTC";

    /// <summary>
    /// Gets or sets the IANA or Windows timezone identifier used to evaluate the CRON expression.
    /// Defaults to <see cref="DefaultTimeZoneId"/> (<c>"UTC"</c>).
    /// </summary>
    public string TimeZoneId { get; set; } = DefaultTimeZoneId;

    /// <summary>
    /// Gets or sets the policy applied when a scheduled tick is delayed beyond the broker's misfire grace period.
    /// Defaults to <see cref="RecurringMisfirePolicy.SkipMissed"/>.
    /// </summary>
    public RecurringMisfirePolicy MisfirePolicy { get; set; } = RecurringMisfirePolicy.SkipMissed;

    /// <summary>
    /// Gets or sets an optional FIFO partition key applied to each fired message envelope.
    /// </summary>
    public string? PartitionKey { get; set; }

    /// <summary>
    /// Gets or sets an optional dot-delimited routing key applied to each fired message envelope.
    /// </summary>
    public string? RoutingKey { get; set; }

    /// <summary>
    /// Gets or sets an optional time-to-live applied relative to each individual firing timestamp.
    /// </summary>
    public TimeSpan? TimeToLive { get; set; }

    /// <summary>
    /// Gets the mutable dictionary of custom headers cloned onto each fired message envelope.
    /// </summary>
    public IDictionary<string, string> Headers { get; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
}
