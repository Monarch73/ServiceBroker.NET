using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies parsing, validation, calendar edge cases, POSIX DOM/DOW semantics, and DST transition handling
/// for <see cref="CronExpression"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class CronExpressionTests
{
    [TestMethod]
    public void Parse_FiveFieldAndSixFieldExpressions_SetHasSecondsFieldAndRawExpression()
    {
        CronExpression fiveField = CronExpression.Parse("  */5 * * * *  ");
        Assert.IsFalse(fiveField.HasSecondsField);
        Assert.AreEqual("*/5 * * * *", fiveField.RawExpression);
        Assert.AreEqual("*/5 * * * *", fiveField.ToString());

        CronExpression sixField = CronExpression.Parse("*/10 * * * * *");
        Assert.IsTrue(sixField.HasSecondsField);
        Assert.AreEqual("*/10 * * * * *", sixField.RawExpression);

        DateTimeOffset after = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 5, 0, TimeSpan.Zero),
            fiveField.GetNextOccurrence(after, TimeZoneInfo.Utc));
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 0, 10, TimeSpan.Zero),
            sixField.GetNextOccurrence(after, TimeZoneInfo.Utc));
    }

    [TestMethod]
    public void Parse_RangesListsStepsAndNames_EvaluateExpectedOccurrences()
    {
        CronExpression weekdays = CronExpression.Parse("0 2 * * 1-5");
        // 2026-06-05 is Friday
        DateTimeOffset afterFriday = new(2026, 6, 5, 2, 0, 0, TimeSpan.Zero);
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 8, 2, 0, 0, TimeSpan.Zero),
            weekdays.GetNextOccurrence(afterFriday, TimeZoneInfo.Utc));

        CronExpression bimonthly = CronExpression.Parse("0 0 1,15 * *");
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero),
            bimonthly.GetNextOccurrence(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
        Assert.AreEqual(
            new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero),
            bimonthly.GetNextOccurrence(new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));

        CronExpression named = CronExpression.Parse("0 9 * jan,jun mon-fri");
        // 2026-05-31 is Sunday -> next match is Monday 2026-06-01 09:00 UTC
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 9, 0, 0, TimeSpan.Zero),
            named.GetNextOccurrence(new DateTimeOffset(2026, 5, 31, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
        // After 2026-06-30 -> next match is Friday 2027-01-01 09:00 UTC
        Assert.AreEqual(
            new DateTimeOffset(2027, 1, 1, 9, 0, 0, TimeSpan.Zero),
            named.GetNextOccurrence(new DateTimeOffset(2026, 6, 30, 10, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));

        CronExpression offsetStep = CronExpression.Parse("5/15 * * * *");
        DateTimeOffset start = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 5, 0, TimeSpan.Zero),
            offsetStep.GetNextOccurrence(start, TimeZoneInfo.Utc));
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 20, 0, TimeSpan.Zero),
            offsetStep.GetNextOccurrence(new DateTimeOffset(2026, 6, 1, 12, 5, 0, TimeSpan.Zero), TimeZoneInfo.Utc));

        CronExpression rangeStep = CronExpression.Parse("1-5/2 * * * *");
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 1, 0, TimeSpan.Zero),
            rangeStep.GetNextOccurrence(start, TimeZoneInfo.Utc));
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 3, 0, TimeSpan.Zero),
            rangeStep.GetNextOccurrence(new DateTimeOffset(2026, 6, 1, 12, 1, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 5, 0, TimeSpan.Zero),
            rangeStep.GetNextOccurrence(new DateTimeOffset(2026, 6, 1, 12, 3, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 13, 1, 0, TimeSpan.Zero),
            rangeStep.GetNextOccurrence(new DateTimeOffset(2026, 6, 1, 12, 5, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
    }

    [TestMethod]
    public void Parse_SundayZeroAndSeven_AreEquivalent()
    {
        CronExpression sundayZero = CronExpression.Parse("0 0 * * 0");
        CronExpression sundaySeven = CronExpression.Parse("0 0 * * 7");
        CronExpression sundayName = CronExpression.Parse("0 0 * * SUN");

        // 2026-06-06 is Saturday -> Sunday is 2026-06-07
        DateTimeOffset after = new(2026, 6, 6, 12, 0, 0, TimeSpan.Zero);
        DateTimeOffset expected = new(2026, 6, 7, 0, 0, 0, TimeSpan.Zero);

        Assert.AreEqual(expected, sundayZero.GetNextOccurrence(after, TimeZoneInfo.Utc));
        Assert.AreEqual(expected, sundaySeven.GetNextOccurrence(after, TimeZoneInfo.Utc));
        Assert.AreEqual(expected, sundayName.GetNextOccurrence(after, TimeZoneInfo.Utc));
    }

    [TestMethod]
    [DataRow("@yearly", 2026, 6, 1, 2027, 1, 1, 0, 0)]
    [DataRow("@annually", 2026, 6, 1, 2027, 1, 1, 0, 0)]
    [DataRow("@monthly", 2026, 6, 15, 2026, 7, 1, 0, 0)]
    [DataRow("@weekly", 2026, 6, 3, 2026, 6, 7, 0, 0)] // 2026-06-07 is Sunday
    [DataRow("@daily", 2026, 6, 3, 2026, 6, 4, 0, 0)]
    [DataRow("@midnight", 2026, 6, 3, 2026, 6, 4, 0, 0)]
    [DataRow("@hourly", 2026, 6, 3, 2026, 6, 3, 1, 0)]
    [DataRow("@DAILY", 2026, 6, 3, 2026, 6, 4, 0, 0)]
    public void Parse_StandardMacros_ReturnExpectedNextOccurrence(
        string macro,
        int startYear,
        int startMonth,
        int startDay,
        int expectedYear,
        int expectedMonth,
        int expectedDay,
        int expectedHour,
        int expectedMinute)
    {
        CronExpression cron = CronExpression.Parse(macro);
        DateTimeOffset after = new(startYear, startMonth, startDay, 0, 30, 0, TimeSpan.Zero);
        DateTimeOffset expected = new(expectedYear, expectedMonth, expectedDay, expectedHour, expectedMinute, 0, TimeSpan.Zero);

        Assert.AreEqual(expected, cron.GetNextOccurrence(after, TimeZoneInfo.Utc));
    }

    [TestMethod]
    public void GetNextOccurrence_PosixDomAndDowBothRestricted_UsesOrSemantics()
    {
        CronExpression cron = CronExpression.Parse("0 0 15 * MON");

        // 2026-06-14 is Sunday -> Monday 2026-06-15 matches both
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero),
            cron.GetNextOccurrence(new DateTimeOffset(2026, 6, 14, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));

        // 2026-06-07 is Sunday -> Monday 2026-06-08 matches DOW even though DOM is 8
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 8, 0, 0, 0, TimeSpan.Zero),
            cron.GetNextOccurrence(new DateTimeOffset(2026, 6, 7, 12, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));

        // 2026-07-14 is Tuesday -> Wednesday 2026-07-15 matches DOM even though DOW is WED
        Assert.AreEqual(
            new DateTimeOffset(2026, 7, 15, 0, 0, 0, TimeSpan.Zero),
            cron.GetNextOccurrence(new DateTimeOffset(2026, 7, 14, 12, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
    }

    [TestMethod]
    public void GetNextOccurrence_LeapYearAndImpossibleDates_HandledCorrectly()
    {
        CronExpression leapDay = CronExpression.Parse("0 0 29 2 *");
        Assert.AreEqual(
            new DateTimeOffset(2028, 2, 29, 0, 0, 0, TimeSpan.Zero),
            leapDay.GetNextOccurrence(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));

        // 2100 is not a leap year; next leap year after 2096 is 2104.
        Assert.AreEqual(
            new DateTimeOffset(2104, 2, 29, 0, 0, 0, TimeSpan.Zero),
            leapDay.GetNextOccurrence(new DateTimeOffset(2096, 3, 1, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));

        Assert.IsNull(CronExpression.Parse("0 0 31 2 *").GetNextOccurrence(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
        Assert.IsNull(CronExpression.Parse("0 0 30 2 *").GetNextOccurrence(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
        Assert.IsNull(CronExpression.Parse("0 0 31 4 *").GetNextOccurrence(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), TimeZoneInfo.Utc));
    }

    [TestMethod]
    public void GetNextOccurrence_SubSecondBoundaryAndMaxValue_AreStrictlyGreaterAndSafe()
    {
        CronExpression everySecond = CronExpression.Parse("* * * * * *");
        DateTimeOffset halfSecond = new(2026, 6, 1, 12, 0, 0, 500, TimeSpan.Zero);
        DateTimeOffset? next = everySecond.GetNextOccurrence(halfSecond, TimeZoneInfo.Utc);

        Assert.AreEqual(new DateTimeOffset(2026, 6, 1, 12, 0, 1, TimeSpan.Zero), next);
        Assert.IsTrue(next > halfSecond);

        DateTimeOffset exactSecond = new(2026, 6, 1, 12, 0, 1, TimeSpan.Zero);
        Assert.AreEqual(
            new DateTimeOffset(2026, 6, 1, 12, 0, 2, TimeSpan.Zero),
            everySecond.GetNextOccurrence(exactSecond, TimeZoneInfo.Utc));

        Assert.IsNull(everySecond.GetNextOccurrence(DateTimeOffset.MaxValue, TimeZoneInfo.Utc));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("   ")]
    public void Parse_NullOrWhitespace_ThrowsArgumentExceptionAndTryParseReturnsFalse(string? expression)
    {
        Assert.IsFalse(CronExpression.TryParse(expression, out CronExpression? parsed));
        Assert.IsNull(parsed);
        Assert.Throws<ArgumentException>(() => CronExpression.Parse(expression!));
    }

    [TestMethod]
    [DataRow("* * * *")]
    [DataRow("* * * * * * *")]
    [DataRow("@unknown")]
    [DataRow("60 * * * *")]
    [DataRow("0 24 * * *")]
    [DataRow("0 0 0 * *")]
    [DataRow("0 0 32 * *")]
    [DataRow("0 0 1 0 *")]
    [DataRow("0 0 1 13 *")]
    [DataRow("0 0 * * 8")]
    [DataRow("60 * * * * *")]
    [DataRow("10-5 * * * *")]
    [DataRow("*/0 * * * *")]
    [DataRow("*/-1 * * * *")]
    [DataRow("1/2/3 * * * *")]
    [DataRow("1,,2 * * * *")]
    [DataRow(",1 * * * *")]
    [DataRow("1, * * * *")]
    [DataRow("0 0 * FOO *")]
    [DataRow("0 0 * * FUNDAY")]
    [DataRow("abc * * * *")]
    public void Parse_InvalidExpressions_ThrowFormatExceptionAndTryParseReturnsFalse(string expression)
    {
        Assert.IsFalse(CronExpression.TryParse(expression, out CronExpression? parsed));
        Assert.IsNull(parsed);
        Assert.ThrowsExactly<FormatException>(() => CronExpression.Parse(expression));
    }

    [TestMethod]
    public void Parse_ExceedsMaxLength_ThrowsFormatException()
    {
        string tooLong = new('*', CronExpression.MaxExpressionLength + 1);
        Assert.IsFalse(CronExpression.TryParse(tooLong, out CronExpression? parsed));
        Assert.IsNull(parsed);
        Assert.ThrowsExactly<FormatException>(() => CronExpression.Parse(tooLong));
    }

    [TestMethod]
    [DataRow("America/New_York")]
    [DataRow("Eastern Standard Time")]
    public void GetNextOccurrence_UsSpringForward_DailyShiftsToTransitionAndCoalescesInGapTicks(string timeZoneId)
    {
        TimeZoneInfo tz = CronExpression.ResolveTimeZone(timeZoneId);

        // 2026-03-08: US Eastern jumps from 02:00 EST (07:00Z) to 03:00 EDT (07:00Z).
        CronExpression dailyInGap = CronExpression.Parse("30 2 * * *");
        DateTimeOffset dayBefore = new(2026, 3, 7, 7, 30, 0, TimeSpan.Zero); // 02:30 EST
        DateTimeOffset? springForwardFire = dailyInGap.GetNextOccurrence(dayBefore, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 8, 7, 0, 0, TimeSpan.Zero), springForwardFire); // 03:00 EDT

        DateTimeOffset? dayAfter = dailyInGap.GetNextOccurrence(springForwardFire!.Value, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 9, 6, 30, 0, TimeSpan.Zero), dayAfter); // 02:30 EDT

        // */15 * * * * coalesces 02:00/02:15/02:30/02:45 into single 03:00 EDT fire, then moves to 03:15 EDT.
        CronExpression every15 = CronExpression.Parse("*/15 * * * *");
        DateTimeOffset at0145Est = new(2026, 3, 8, 6, 45, 0, TimeSpan.Zero);
        DateTimeOffset? atTransition = every15.GetNextOccurrence(at0145Est, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 8, 7, 0, 0, TimeSpan.Zero), atTransition); // 03:00 EDT

        DateTimeOffset? afterTransition = every15.GetNextOccurrence(atTransition!.Value, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 8, 7, 15, 0, TimeSpan.Zero), afterTransition); // 03:15 EDT
    }

    [TestMethod]
    public void GetNextOccurrence_EuropeBerlinSpringForward_DailyShiftsToTransitionAndCoalescesInGapTicks()
    {
        TimeZoneInfo berlin = CronExpression.ResolveTimeZone("Europe/Berlin");

        // 2026-03-29: Europe/Berlin jumps from 02:00 CET (01:00Z) to 03:00 CEST (01:00Z).
        CronExpression dailyInGap = CronExpression.Parse("30 2 * * *");
        DateTimeOffset dayBefore = new(2026, 3, 28, 1, 30, 0, TimeSpan.Zero); // 02:30 CET
        DateTimeOffset? springForwardFire = dailyInGap.GetNextOccurrence(dayBefore, berlin);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 29, 1, 0, 0, TimeSpan.Zero), springForwardFire); // 03:00 CEST

        DateTimeOffset? dayAfter = dailyInGap.GetNextOccurrence(springForwardFire!.Value, berlin);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 30, 0, 30, 0, TimeSpan.Zero), dayAfter); // 02:30 CEST

        CronExpression every15 = CronExpression.Parse("*/15 * * * *");
        DateTimeOffset? atTransition = every15.GetNextOccurrence(new DateTimeOffset(2026, 3, 29, 0, 45, 0, TimeSpan.Zero), berlin);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 29, 1, 0, 0, TimeSpan.Zero), atTransition);

        DateTimeOffset? afterTransition = every15.GetNextOccurrence(atTransition!.Value, berlin);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 29, 1, 15, 0, TimeSpan.Zero), afterTransition);
    }

    [TestMethod]
    [DataRow("America/New_York")]
    [DataRow("Eastern Standard Time")]
    public void GetNextOccurrence_UsFallBack_FiresOnceOnFirstOffsetAndNeverDoubleFires(string timeZoneId)
    {
        TimeZoneInfo tz = CronExpression.ResolveTimeZone(timeZoneId);

        // 2026-11-01: 01:00..01:59 occurs twice (EDT UTC-4 = 05:00..05:59Z, then EST UTC-5 = 06:00..06:59Z).
        CronExpression dailyAmbiguous = CronExpression.Parse("30 1 * * *");
        DateTimeOffset before = new(2026, 11, 1, 0, 0, 0, TimeSpan.Zero);

        DateTimeOffset? firstFire = dailyAmbiguous.GetNextOccurrence(before, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero), firstFire); // 01:30 EDT

        // After first fire -> skips repeated 01:30 EST (06:30Z) and advances to next day.
        DateTimeOffset? nextDay = dailyAmbiguous.GetNextOccurrence(firstFire!.Value, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 11, 2, 6, 30, 0, TimeSpan.Zero), nextDay); // 01:30 EST

        // Starting inside the second pass (01:10 EST = 06:10Z) MUST NOT fire 01:30 EST (06:30Z).
        DateTimeOffset insideSecondPass = new(2026, 11, 1, 6, 10, 0, TimeSpan.Zero);
        Assert.AreEqual(
            new DateTimeOffset(2026, 11, 2, 6, 30, 0, TimeSpan.Zero),
            dailyAmbiguous.GetNextOccurrence(insideSecondPass, tz));

        // */30 * * * * fires 01:00 EDT -> 01:30 EDT -> 02:00 EST (zero duplicate 01:00/01:30).
        CronExpression every30 = CronExpression.Parse("*/30 * * * *");
        DateTimeOffset? t1 = every30.GetNextOccurrence(new DateTimeOffset(2026, 11, 1, 4, 30, 0, TimeSpan.Zero), tz);
        Assert.AreEqual(new DateTimeOffset(2026, 11, 1, 5, 0, 0, TimeSpan.Zero), t1); // 01:00 EDT

        DateTimeOffset? t2 = every30.GetNextOccurrence(t1!.Value, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero), t2); // 01:30 EDT

        DateTimeOffset? t3 = every30.GetNextOccurrence(t2!.Value, tz);
        Assert.AreEqual(new DateTimeOffset(2026, 11, 1, 7, 0, 0, TimeSpan.Zero), t3); // 02:00 EST

        // Inside second pass at 01:05 EST (06:05Z) skips repeated 01:30 EST -> 02:00 EST (07:00Z).
        Assert.AreEqual(
            new DateTimeOffset(2026, 11, 1, 7, 0, 0, TimeSpan.Zero),
            every30.GetNextOccurrence(new DateTimeOffset(2026, 11, 1, 6, 5, 0, TimeSpan.Zero), tz));
    }

    [TestMethod]
    public void GetNextOccurrence_EuropeBerlinFallBack_FiresOnceOnFirstOffsetAndNeverDoubleFires()
    {
        TimeZoneInfo berlin = CronExpression.ResolveTimeZone("Europe/Berlin");

        // 2026-10-25: 02:00..02:59 occurs twice (CEST UTC+2 = 00:00..00:59Z, then CET UTC+1 = 01:00..01:59Z).
        CronExpression dailyAmbiguous = CronExpression.Parse("30 2 * * *");
        DateTimeOffset? firstFire = dailyAmbiguous.GetNextOccurrence(new DateTimeOffset(2026, 10, 24, 22, 0, 0, TimeSpan.Zero), berlin);
        Assert.AreEqual(new DateTimeOffset(2026, 10, 25, 0, 30, 0, TimeSpan.Zero), firstFire); // 02:30 CEST

        DateTimeOffset? nextDay = dailyAmbiguous.GetNextOccurrence(firstFire!.Value, berlin);
        Assert.AreEqual(new DateTimeOffset(2026, 10, 26, 1, 30, 0, TimeSpan.Zero), nextDay); // 02:30 CET

        // Inside second pass at 02:10 CET (01:10Z) MUST NOT fire 02:30 CET (01:30Z).
        Assert.AreEqual(
            new DateTimeOffset(2026, 10, 26, 1, 30, 0, TimeSpan.Zero),
            dailyAmbiguous.GetNextOccurrence(new DateTimeOffset(2026, 10, 25, 1, 10, 0, TimeSpan.Zero), berlin));
    }

    [TestMethod]
    public void ResolveTimeZone_SupportsUtcIanaWindowsAndRejectsUnknown()
    {
        Assert.AreEqual(TimeZoneInfo.Utc, CronExpression.ResolveTimeZone(null));
        Assert.AreEqual(TimeZoneInfo.Utc, CronExpression.ResolveTimeZone(string.Empty));
        Assert.AreEqual(TimeZoneInfo.Utc, CronExpression.ResolveTimeZone("   "));
        Assert.AreEqual(TimeZoneInfo.Utc, CronExpression.ResolveTimeZone("UTC"));
        Assert.AreEqual(TimeZoneInfo.Utc, CronExpression.ResolveTimeZone("  utc  "));

        TimeZoneInfo berlin = CronExpression.ResolveTimeZone("Europe/Berlin");
        Assert.IsNotNull(berlin);

        TimeZoneInfo eastern = CronExpression.ResolveTimeZone("Eastern Standard Time");
        Assert.IsNotNull(eastern);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            CronExpression.ResolveTimeZone("Mars/Olympus_Mons"));
    }
}
