using ServiceBroker.Net.Client.Extensibility;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Validates and classifies client-side scheduling timestamps and relative delays against
/// the native SQL Server <c>BEGIN CONVERSATION TIMER</c> upper bound (<see cref="MaxScheduleDelay"/>).
/// </summary>
internal static class ScheduleDelayPolicy
{
    public static readonly TimeSpan MaxScheduleDelay = ScheduleDelayLimits.MaxScheduleDelay;

    public static DateTimeOffset ValidateAndClassify(
        DateTimeOffset scheduledEnqueueTime,
        TimeProvider timeProvider,
        out DateTimeOffset scheduledUtc,
        out bool isFuture)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);

        scheduledUtc = scheduledEnqueueTime.ToUniversalTime();
        DateTimeOffset nowUtc = timeProvider.GetUtcNow();
        TimeSpan delay = scheduledUtc - nowUtc;
        if (delay > MaxScheduleDelay)
        {
            throw new ArgumentOutOfRangeException(
                nameof(scheduledEnqueueTime),
                scheduledEnqueueTime,
                $"Scheduled enqueue delay cannot exceed {MaxScheduleDelay.TotalSeconds:N0} seconds (~68 years).");
        }

        isFuture = delay > TimeSpan.Zero;
        return nowUtc;
    }

    public static DateTimeOffset ClassifyOptional(
        DateTimeOffset? scheduledEnqueueTime,
        TimeProvider timeProvider,
        out DateTimeOffset scheduledUtc,
        out bool isFuture)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);

        if (scheduledEnqueueTime is { } targetTime)
        {
            return ValidateAndClassify(targetTime, timeProvider, out scheduledUtc, out isFuture);
        }

        DateTimeOffset nowUtc = timeProvider.GetUtcNow();
        scheduledUtc = nowUtc;
        isFuture = false;
        return nowUtc;
    }

    public static DateTimeOffset ValidateDelay(TimeSpan delay, TimeProvider timeProvider) =>
        ScheduleDelayLimits.ValidateDelay(delay, timeProvider);

    public static Guid ResolveScheduleTokenId(Guid? requestedTokenId)
    {
        if (requestedTokenId is not { } tokenId)
        {
            return Guid.CreateVersion7();
        }

        if (tokenId == Guid.Empty)
        {
            throw new ArgumentException("SendContext.ScheduleTokenId cannot be Guid.Empty.", nameof(requestedTokenId));
        }

        return tokenId;
    }

    public static void ValidateOptionalScheduleTokenId(Guid? requestedTokenId)
    {
        if (requestedTokenId is { } tokenId && tokenId == Guid.Empty)
        {
            throw new ArgumentException("SendContext.ScheduleTokenId cannot be Guid.Empty.", nameof(requestedTokenId));
        }
    }
}
