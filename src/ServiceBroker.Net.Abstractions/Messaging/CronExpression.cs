using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Zero-dependency, immutable CRON expression parser and DST-safe UTC occurrence evaluator.
/// Supports 5-field standard CRON (<c>minute hour dom month dow</c>), 6-field CRON with leading seconds,
/// standard <c>@</c> macros, named months/days-of-week, and POSIX day-of-month / day-of-week OR semantics.
/// </summary>
public sealed class CronExpression
{
    /// <summary>
    /// Maximum allowed length in characters for a CRON expression string.
    /// </summary>
    public const int MaxExpressionLength = 128;

    /// <summary>
    /// Maximum number of calendar years searched forward by <see cref="GetNextOccurrence"/> before returning <see langword="null"/>.
    /// </summary>
    public const int MaxSearchYears = 100;

    private const int SecondsMin = 0;
    private const int SecondsMax = 59;
    private const int MinutesMin = 0;
    private const int MinutesMax = 59;
    private const int HoursMin = 0;
    private const int HoursMax = 23;
    private const int DayOfMonthMin = 1;
    private const int DayOfMonthMax = 31;
    private const int MonthMin = 1;
    private const int MonthMax = 12;
    private const int DayOfWeekMin = 0;
    private const int DayOfWeekMax = 7;

    private static readonly char[] FieldSeparators = [' ', '\t'];

    private static readonly Dictionary<string, string> Macros = new(StringComparer.OrdinalIgnoreCase)
    {
        ["@yearly"] = "0 0 1 1 *",
        ["@annually"] = "0 0 1 1 *",
        ["@monthly"] = "0 0 1 * *",
        ["@weekly"] = "0 0 * * 0",
        ["@daily"] = "0 0 * * *",
        ["@midnight"] = "0 0 * * *",
        ["@hourly"] = "0 * * * *",
    };

    private static readonly Dictionary<string, int> MonthNames = new(StringComparer.OrdinalIgnoreCase)
    {
        ["JAN"] = 1,
        ["FEB"] = 2,
        ["MAR"] = 3,
        ["APR"] = 4,
        ["MAY"] = 5,
        ["JUN"] = 6,
        ["JUL"] = 7,
        ["AUG"] = 8,
        ["SEP"] = 9,
        ["OCT"] = 10,
        ["NOV"] = 11,
        ["DEC"] = 12,
    };

    private static readonly Dictionary<string, int> DayOfWeekNames = new(StringComparer.OrdinalIgnoreCase)
    {
        ["SUN"] = 0,
        ["MON"] = 1,
        ["TUE"] = 2,
        ["WED"] = 3,
        ["THU"] = 4,
        ["FRI"] = 5,
        ["SAT"] = 6,
    };

    private readonly ulong _secondsMask;
    private readonly ulong _minutesMask;
    private readonly ulong _hoursMask;
    private readonly ulong _daysOfMonthMask;
    private readonly ulong _monthsMask;
    private readonly ulong _daysOfWeekMask;
    private readonly bool _domIsWildcard;
    private readonly bool _dowIsWildcard;

    private CronExpression(
        string rawExpression,
        bool hasSecondsField,
        ulong secondsMask,
        ulong minutesMask,
        ulong hoursMask,
        ulong daysOfMonthMask,
        ulong monthsMask,
        ulong daysOfWeekMask,
        bool domIsWildcard,
        bool dowIsWildcard)
    {
        RawExpression = rawExpression;
        HasSecondsField = hasSecondsField;
        _secondsMask = secondsMask;
        _minutesMask = minutesMask;
        _hoursMask = hoursMask;
        _daysOfMonthMask = daysOfMonthMask;
        _monthsMask = monthsMask;
        _daysOfWeekMask = daysOfWeekMask;
        _domIsWildcard = domIsWildcard;
        _dowIsWildcard = dowIsWildcard;
    }

    /// <summary>
    /// Gets the trimmed CRON expression string originally supplied to <see cref="Parse"/> or <see cref="TryParse"/>.
    /// </summary>
    public string RawExpression { get; }

    /// <summary>
    /// Gets a value indicating whether this expression uses 6-field syntax with a leading seconds field.
    /// </summary>
    public bool HasSecondsField { get; }

    /// <summary>
    /// Parses a 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.
    /// </summary>
    /// <param name="expression">The CRON expression string to parse.</param>
    /// <returns>The parsed <see cref="CronExpression"/> instance.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="expression"/> is null, empty, or whitespace.</exception>
    /// <exception cref="FormatException">Thrown when <paramref name="expression"/> exceeds <see cref="MaxExpressionLength"/> or is syntactically invalid.</exception>
    public static CronExpression Parse(string expression)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(expression);

        if (!TryParseCore(expression, out CronExpression? result, out string? error))
        {
            throw new FormatException(error);
        }

        return result;
    }

    /// <summary>
    /// Attempts to parse a 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.
    /// </summary>
    /// <param name="expression">The CRON expression string to parse.</param>
    /// <param name="result">When this method returns <see langword="true"/>, contains the parsed <see cref="CronExpression"/>.</param>
    /// <returns><see langword="true"/> if parsing succeeded; otherwise <see langword="false"/>.</returns>
    public static bool TryParse(string? expression, [NotNullWhen(true)] out CronExpression? result) =>
        TryParseCore(expression, out result, out _);

    /// <summary>
    /// Resolves an IANA or Windows timezone identifier to a <see cref="TimeZoneInfo"/> instance.
    /// Null, empty, or whitespace defaults to <see cref="TimeZoneInfo.Utc"/>.
    /// </summary>
    /// <param name="timeZoneId">The timezone identifier to resolve, or <see langword="null"/>/whitespace for UTC.</param>
    /// <returns>The resolved <see cref="TimeZoneInfo"/> instance.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="timeZoneId"/> is unknown or invalid.</exception>
    public static TimeZoneInfo ResolveTimeZone(string? timeZoneId)
    {
        if (string.IsNullOrWhiteSpace(timeZoneId))
        {
            return TimeZoneInfo.Utc;
        }

        string trimmed = timeZoneId.Trim();
        if (string.Equals(trimmed, "UTC", StringComparison.OrdinalIgnoreCase))
        {
            return TimeZoneInfo.Utc;
        }

        try
        {
            return TimeZoneInfo.FindSystemTimeZoneById(trimmed);
        }
        catch (Exception ex) when (ex is TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            throw new ServiceBrokerConfigurationException(
                $"Timezone identifier '{trimmed}' could not be resolved.",
                ex);
        }
    }

    /// <summary>
    /// Computes the next whole-second UTC occurrence strictly greater than <paramref name="afterUtc"/>
    /// evaluated in the specified <paramref name="timeZone"/>.
    /// </summary>
    /// <param name="afterUtc">The reference timestamp; the returned occurrence is strictly greater than this instant.</param>
    /// <param name="timeZone">The timezone used to evaluate CRON wall-clock fields and DST transitions.</param>
    /// <returns>The next UTC occurrence, or <see langword="null"/> if no occurrence exists within <see cref="MaxSearchYears"/> years.</returns>
    public DateTimeOffset? GetNextOccurrence(DateTimeOffset afterUtc, TimeZoneInfo timeZone)
    {
        ArgumentNullException.ThrowIfNull(timeZone);

        DateTimeOffset utcAfter = afterUtc.ToUniversalTime();
        long truncatedUtcTicks = utcAfter.UtcTicks - (utcAfter.UtcTicks % TimeSpan.TicksPerSecond);
        if (truncatedUtcTicks > DateTime.MaxValue.Ticks - TimeSpan.TicksPerSecond)
        {
            return null;
        }

        DateTime utcCursor = new(truncatedUtcTicks + TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        DateTime localCursor = ToUnspecifiedLocal(utcCursor, timeZone);
        int maxYear = Math.Min(DateTime.MaxValue.Year, localCursor.Year + MaxSearchYears);

        while (FindNextLocalMatch(ref localCursor, maxYear))
        {
            if (timeZone.IsInvalidTime(localCursor))
            {
                DateTime? transitionUtc = FindSpringForwardTransitionUtc(localCursor, timeZone);
                if (transitionUtc is null)
                {
                    return null;
                }

                if (transitionUtc.Value > utcAfter.UtcDateTime)
                {
                    return new DateTimeOffset(transitionUtc.Value, TimeSpan.Zero);
                }

                if (!TryAdvancePastLocalCandidate(ref localCursor, utcCursor, timeZone))
                {
                    return null;
                }

                continue;
            }

            DateTime candidateUtc;
            if (timeZone.IsAmbiguousTime(localCursor))
            {
                TimeSpan firstOffset = GetFirstChronologicalOffset(timeZone.GetAmbiguousTimeOffsets(localCursor));
                long utcTicks = localCursor.Ticks - firstOffset.Ticks;
                if (utcTicks < DateTime.MinValue.Ticks || utcTicks > DateTime.MaxValue.Ticks)
                {
                    return null;
                }

                candidateUtc = new DateTime(utcTicks, DateTimeKind.Utc);
            }
            else
            {
                candidateUtc = TimeZoneInfo.ConvertTimeToUtc(localCursor, timeZone);
            }

            if (candidateUtc > utcAfter.UtcDateTime)
            {
                return new DateTimeOffset(candidateUtc, TimeSpan.Zero);
            }

            if (!TryAdvanceOneSecond(ref localCursor, maxYear))
            {
                return null;
            }
        }

        return null;
    }

    /// <summary>
    /// Returns the trimmed raw CRON expression string.
    /// </summary>
    /// <returns>The value of <see cref="RawExpression"/>.</returns>
    public override string ToString() => RawExpression;

    private static bool TryParseCore(
        string? expression,
        [NotNullWhen(true)] out CronExpression? result,
        [NotNullWhen(false)] out string? error)
    {
        result = null;

        if (string.IsNullOrWhiteSpace(expression))
        {
            error = "CRON expression cannot be null, empty, or whitespace.";
            return false;
        }

        if (expression.Length > MaxExpressionLength)
        {
            error = $"CRON expression exceeds the maximum length of {MaxExpressionLength} characters.";
            return false;
        }

        string trimmed = expression.Trim();
        string normalized = trimmed;

        if (trimmed.StartsWith('@'))
        {
            if (!Macros.TryGetValue(trimmed, out string? expanded))
            {
                error = $"Unknown CRON macro '{trimmed}'.";
                return false;
            }

            normalized = expanded;
        }

        string[] fields = normalized.Split(FieldSeparators, StringSplitOptions.RemoveEmptyEntries);
        if (fields.Length is not (5 or 6))
        {
            error = $"CRON expression '{trimmed}' must have 5 or 6 fields (found {fields.Length}).";
            return false;
        }

        bool hasSecondsField = fields.Length == 6;
        int offset = hasSecondsField ? 1 : 0;

        ulong secondsMask = 1UL;
        if (hasSecondsField && !TryParseField(fields[0], "seconds", SecondsMin, SecondsMax, nameMap: null, isDayOfWeek: false, out secondsMask, out error))
        {
            return false;
        }

        if (!TryParseField(fields[offset], "minutes", MinutesMin, MinutesMax, nameMap: null, isDayOfWeek: false, out ulong minutesMask, out error))
        {
            return false;
        }

        if (!TryParseField(fields[offset + 1], "hours", HoursMin, HoursMax, nameMap: null, isDayOfWeek: false, out ulong hoursMask, out error))
        {
            return false;
        }

        if (!TryParseField(fields[offset + 2], "day-of-month", DayOfMonthMin, DayOfMonthMax, nameMap: null, isDayOfWeek: false, out ulong daysOfMonthMask, out error))
        {
            return false;
        }

        if (!TryParseField(fields[offset + 3], "month", MonthMin, MonthMax, MonthNames, isDayOfWeek: false, out ulong monthsMask, out error))
        {
            return false;
        }

        if (!TryParseField(fields[offset + 4], "day-of-week", DayOfWeekMin, DayOfWeekMax, DayOfWeekNames, isDayOfWeek: true, out ulong daysOfWeekMask, out error))
        {
            return false;
        }

        bool domIsWildcard = string.Equals(fields[offset + 2], "*", StringComparison.Ordinal);
        bool dowIsWildcard = string.Equals(fields[offset + 4], "*", StringComparison.Ordinal);

        result = new CronExpression(
            trimmed,
            hasSecondsField,
            secondsMask,
            minutesMask,
            hoursMask,
            daysOfMonthMask,
            monthsMask,
            daysOfWeekMask,
            domIsWildcard,
            dowIsWildcard);
        error = null;
        return true;
    }

    private static bool TryParseField(
        string field,
        string fieldName,
        int min,
        int max,
        Dictionary<string, int>? nameMap,
        bool isDayOfWeek,
        out ulong mask,
        [NotNullWhen(false)] out string? error)
    {
        mask = 0;

        if (string.IsNullOrEmpty(field))
        {
            error = $"CRON {fieldName} field cannot be empty.";
            return false;
        }

        string[] segments = field.Split(',', StringSplitOptions.None);
        foreach (string segment in segments)
        {
            if (string.IsNullOrEmpty(segment))
            {
                error = $"CRON {fieldName} field '{field}' contains an empty list element.";
                return false;
            }

            if (!TryParseSegment(segment, fieldName, min, max, nameMap, isDayOfWeek, ref mask, out error))
            {
                return false;
            }
        }

        error = null;
        return true;
    }

    private static bool TryParseSegment(
        string segment,
        string fieldName,
        int min,
        int max,
        Dictionary<string, int>? nameMap,
        bool isDayOfWeek,
        ref ulong mask,
        [NotNullWhen(false)] out string? error)
    {
        string[] slashParts = segment.Split('/', StringSplitOptions.None);
        if (slashParts.Length > 2)
        {
            error = $"CRON {fieldName} segment '{segment}' contains duplicate '/' step separators.";
            return false;
        }

        string rangePart = slashParts[0];
        bool hasStep = slashParts.Length == 2;
        int step = 1;

        if (hasStep)
        {
            string stepText = slashParts[1];
            if (string.IsNullOrEmpty(stepText)
                || !int.TryParse(stepText, NumberStyles.None, CultureInfo.InvariantCulture, out step)
                || step <= 0)
            {
                error = $"CRON {fieldName} segment '{segment}' has an invalid step value '{stepText}'.";
                return false;
            }
        }

        int start;
        int end;

        if (string.Equals(rangePart, "*", StringComparison.Ordinal))
        {
            start = min;
            end = isDayOfWeek ? 6 : max;
        }
        else if (rangePart.Contains('-', StringComparison.Ordinal))
        {
            string[] bounds = rangePart.Split('-', StringSplitOptions.None);
            if (bounds.Length != 2)
            {
                error = $"CRON {fieldName} segment '{segment}' has an invalid range syntax.";
                return false;
            }

            if (!TryParseValue(bounds[0], fieldName, min, max, nameMap, out start, out error)
                || !TryParseValue(bounds[1], fieldName, min, max, nameMap, out end, out error))
            {
                return false;
            }

            if (start > end)
            {
                error = $"CRON {fieldName} range '{rangePart}' is inverted ({start} > {end}).";
                return false;
            }
        }
        else
        {
            if (!TryParseValue(rangePart, fieldName, min, max, nameMap, out start, out error))
            {
                return false;
            }

            end = hasStep ? (isDayOfWeek ? 6 : max) : start;
            if (hasStep && start == 7 && isDayOfWeek)
            {
                end = 7;
            }
        }

        for (int value = start; value <= end; value += step)
        {
            int bit = isDayOfWeek && value == 7 ? 0 : value;
            mask |= 1UL << bit;
        }

        error = null;
        return true;
    }

    private static bool TryParseValue(
        string token,
        string fieldName,
        int min,
        int max,
        Dictionary<string, int>? nameMap,
        out int value,
        [NotNullWhen(false)] out string? error)
    {
        if (string.IsNullOrEmpty(token))
        {
            value = 0;
            error = $"CRON {fieldName} field contains an empty value.";
            return false;
        }

        if (nameMap is not null && nameMap.TryGetValue(token, out value))
        {
            error = null;
            return true;
        }

        if (!int.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out value))
        {
            error = $"CRON {fieldName} token '{token}' is not a valid value.";
            return false;
        }

        if (value < min || value > max)
        {
            error = $"CRON {fieldName} value {value} is out of range ({min}..{max}).";
            return false;
        }

        error = null;
        return true;
    }

    private static bool IsBitSet(ulong mask, int bit) => (mask & (1UL << bit)) != 0;

    private static DateTime ToUnspecifiedLocal(DateTime utcDateTime, TimeZoneInfo timeZone) =>
        DateTime.SpecifyKind(TimeZoneInfo.ConvertTimeFromUtc(utcDateTime, timeZone), DateTimeKind.Unspecified);

    private static TimeSpan GetFirstChronologicalOffset(TimeSpan[] offsets)
    {
        TimeSpan firstOffset = offsets[0];
        for (int i = 1; i < offsets.Length; i++)
        {
            if (offsets[i] > firstOffset)
            {
                firstOffset = offsets[i];
            }
        }

        return firstOffset;
    }

    private static DateTime? FindSpringForwardTransitionUtc(DateTime invalidLocal, TimeZoneInfo timeZone)
    {
        TimeSpan approxOffset = timeZone.GetUtcOffset(invalidLocal);
        long approxUtcTicks = invalidLocal.Ticks - approxOffset.Ticks;
        if (approxUtcTicks < DateTime.MinValue.Ticks || approxUtcTicks > DateTime.MaxValue.Ticks)
        {
            return null;
        }

        DateTime approxUtc = new(approxUtcTicks - (approxUtcTicks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
        DateTime loUtc = approxUtc;
        int guard = 0;

        while (ToUnspecifiedLocal(loUtc, timeZone) >= invalidLocal)
        {
            if (++guard > 48 || loUtc.Ticks < DateTime.MinValue.Ticks + TimeSpan.TicksPerHour)
            {
                return null;
            }

            loUtc = loUtc.AddHours(-1);
        }

        DateTime hiUtc = approxUtc;
        guard = 0;

        while (ToUnspecifiedLocal(hiUtc, timeZone) < invalidLocal)
        {
            if (++guard > 48 || hiUtc.Ticks > DateTime.MaxValue.Ticks - TimeSpan.TicksPerHour)
            {
                return null;
            }

            hiUtc = hiUtc.AddHours(1);
        }

        long loSeconds = loUtc.Ticks / TimeSpan.TicksPerSecond;
        long hiSeconds = hiUtc.Ticks / TimeSpan.TicksPerSecond;

        while (loSeconds + 1 < hiSeconds)
        {
            long midSeconds = loSeconds + ((hiSeconds - loSeconds) / 2);
            DateTime midUtc = new(midSeconds * TimeSpan.TicksPerSecond, DateTimeKind.Utc);
            if (ToUnspecifiedLocal(midUtc, timeZone) < invalidLocal)
            {
                loSeconds = midSeconds;
            }
            else
            {
                hiSeconds = midSeconds;
            }
        }

        return new DateTime(hiSeconds * TimeSpan.TicksPerSecond, DateTimeKind.Utc);
    }

    private static bool TryAdvancePastLocalCandidate(ref DateTime localCursor, DateTime utcCursor, TimeZoneInfo timeZone)
    {
        DateTime localAfterUtcCursor = ToUnspecifiedLocal(utcCursor, timeZone);
        if (localAfterUtcCursor > localCursor)
        {
            localCursor = localAfterUtcCursor;
            return true;
        }

        if (localCursor.Ticks > DateTime.MaxValue.Ticks - TimeSpan.TicksPerSecond)
        {
            return false;
        }

        localCursor = localCursor.AddSeconds(1);
        return true;
    }

    private static bool TryAdvanceOneSecond(ref DateTime localCursor, int maxYear)
    {
        if (localCursor.Ticks > DateTime.MaxValue.Ticks - TimeSpan.TicksPerSecond)
        {
            return false;
        }

        DateTime next = localCursor.AddSeconds(1);
        if (next.Year > maxYear)
        {
            return false;
        }

        localCursor = next;
        return true;
    }

    private bool FindNextLocalMatch(ref DateTime local, int maxYear)
    {
        while (local.Year <= maxYear)
        {
            if (!IsBitSet(_monthsMask, local.Month))
            {
                if (!TryAdvanceMonth(ref local, maxYear))
                {
                    return false;
                }

                continue;
            }

            bool domMatches = IsBitSet(_daysOfMonthMask, local.Day);
            bool dowMatches = IsBitSet(_daysOfWeekMask, (int)local.DayOfWeek);
            bool dayMatches = !_domIsWildcard && !_dowIsWildcard
                ? domMatches || dowMatches
                : domMatches && dowMatches;

            if (!dayMatches)
            {
                if (!TryAdvanceDay(ref local, maxYear))
                {
                    return false;
                }

                continue;
            }

            if (!IsBitSet(_hoursMask, local.Hour))
            {
                if (!TryAdvanceHour(ref local, maxYear))
                {
                    return false;
                }

                continue;
            }

            if (!IsBitSet(_minutesMask, local.Minute))
            {
                if (!TryAdvanceMinute(ref local, maxYear))
                {
                    return false;
                }

                continue;
            }

            if (!IsBitSet(_secondsMask, local.Second))
            {
                if (!TryAdvanceOneSecond(ref local, maxYear))
                {
                    return false;
                }

                continue;
            }

            return true;
        }

        return false;
    }

    private static bool TryAdvanceMonth(ref DateTime local, int maxYear)
    {
        if (local.Month == 12)
        {
            if (local.Year >= maxYear)
            {
                return false;
            }

            local = new DateTime(local.Year + 1, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
            return true;
        }

        local = new DateTime(local.Year, local.Month + 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        return true;
    }

    private static bool TryAdvanceDay(ref DateTime local, int maxYear)
    {
        if (local.Date == DateTime.MaxValue.Date)
        {
            return false;
        }

        DateTime next = local.Date.AddDays(1);
        if (next.Year > maxYear)
        {
            return false;
        }

        local = DateTime.SpecifyKind(next, DateTimeKind.Unspecified);
        return true;
    }

    private static bool TryAdvanceHour(ref DateTime local, int maxYear)
    {
        if (local.Hour == 23)
        {
            return TryAdvanceDay(ref local, maxYear);
        }

        local = new DateTime(local.Year, local.Month, local.Day, local.Hour + 1, 0, 0, DateTimeKind.Unspecified);
        return true;
    }

    private static bool TryAdvanceMinute(ref DateTime local, int maxYear)
    {
        if (local.Minute == 59)
        {
            return TryAdvanceHour(ref local, maxYear);
        }

        local = new DateTime(local.Year, local.Month, local.Day, local.Hour, local.Minute + 1, 0, DateTimeKind.Unspecified);
        return true;
    }
}
