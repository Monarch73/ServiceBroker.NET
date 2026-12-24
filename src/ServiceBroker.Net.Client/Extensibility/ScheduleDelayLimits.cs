namespace ServiceBroker.Net.Client.Extensibility;

/// <summary>
/// Shared scheduling delay limits and overflow-safe delay conversion matching the native SQL Server
/// <c>BEGIN CONVERSATION TIMER</c> upper bound (<see cref="MaxScheduleDelay"/>).
/// </summary>
public static class ScheduleDelayLimits
{
    /// <summary>
    /// Gets the maximum supported relative scheduling delay (<see cref="int.MaxValue"/> seconds, ~68 years).
    /// </summary>
    public static readonly TimeSpan MaxScheduleDelay = TimeSpan.FromSeconds(int.MaxValue);

    /// <summary>
    /// Validates <paramref name="delay"/> against <see cref="MaxScheduleDelay"/> and converts it into a UTC enqueue timestamp.
    /// Non-positive delays resolve to the current UTC time from <paramref name="timeProvider"/>.
    /// </summary>
    /// <param name="delay">The relative delay from the current time.</param>
    /// <param name="timeProvider">The time source used to read the current UTC timestamp.</param>
    /// <returns>The validated UTC enqueue timestamp.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="timeProvider"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when <paramref name="delay"/> exceeds <see cref="MaxScheduleDelay"/> or overflows <see cref="DateTimeOffset.MaxValue"/>.
    /// </exception>
    public static DateTimeOffset ValidateDelay(TimeSpan delay, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);

        if (delay > MaxScheduleDelay)
        {
            throw new ArgumentOutOfRangeException(
                nameof(delay),
                delay,
                $"Scheduled enqueue delay cannot exceed {MaxScheduleDelay.TotalSeconds:N0} seconds (~68 years).");
        }

        DateTimeOffset nowUtc = timeProvider.GetUtcNow();
        if (delay <= TimeSpan.Zero)
        {
            return nowUtc;
        }

        return DateTimeOffset.MaxValue - nowUtc < delay
            ? throw new ArgumentOutOfRangeException(
                nameof(delay),
                delay,
                "Scheduled enqueue time overflows DateTimeOffset.MaxValue.")
            : nowUtc.Add(delay);
    }
}
