using System.Diagnostics;
using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Zero-Docker <see cref="FakeTimeProvider"/> tests for Feature #20 Wave 3 client recurring scheduling,
/// startup declarations, pause preservation, <c>TriggerRecurringNowAsync</c>, misfire policies,
/// ambient trace stripping, and DST spring-forward/fall-back transitions.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class TestHarnessRecurringSchedulingTests
{
    private const string JobsEndpoint = "recurring-jobs";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task UpsertSendAndPublish_AdvanceAcrossTicks_DeliversDistinctIdsAndHeaders()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 3, 1, 10, 0, 0, TimeSpan.Zero));
        await using ServiceProvider provider = BuildHarnessProvider(
            fakeTime,
            cfg =>
            {
                cfg.ReceiveEndpoint(JobsEndpoint, ep => ep.ConfigureConsumer<JobCommandConsumer>());
                cfg.ReceiveEndpoint("job-events", ep => ep.ConfigureConsumer<JobEventConsumer>());
            });
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        using var activitySource = new ActivitySource("UnitTest.Recurring");
        using var listener = new ActivityListener
        {
            ShouldListenTo = static s => s.Name == "UnitTest.Recurring",
            Sample = static (ref _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);

        RecurringScheduleHandle sendHandle;
        RecurringScheduleHandle publishHandle;
        using (Activity? ambient = activitySource.StartActivity("request-setup"))
        {
            Assert.IsNotNull(ambient);
            sendHandle = await harness.RecurringScheduler.UpsertRecurringSendAsync(
                "job-send",
                JobsEndpoint,
                "0 * * * *",
                new RunJobCommand("send-payload"),
                opt =>
                {
                    opt.TimeToLive = TimeSpan.FromMinutes(15);
                    opt.Headers["x-tenant"] = "acme";
                },
                ct);
            publishHandle = await harness.RecurringScheduler.UpsertRecurringPublishAsync(
                "job-publish",
                "0 * * * *",
                new JobTickEvent("pub-payload"),
                cancellationToken: ct);
        }

        Assert.IsFalse(sendHandle.IsPaused);
        Assert.AreEqual(new DateTimeOffset(2026, 3, 1, 11, 0, 0, TimeSpan.Zero), sendHandle.NextFireTimeUtc);
        Assert.IsFalse(publishHandle.IsPaused);
        Assert.AreEqual(2, harness.GetActiveRecurringScheduleCount());

        // Step across 3 hourly ticks, awaiting consumption on each tick so per-tick 15m TTL stays valid.
        for (int tick = 1; tick <= 3; tick++)
        {
            fakeTime.Advance(TimeSpan.FromHours(1));
            int expected = tick;
            await WaitForCountAsync(
                () => harness.Consumed.Snapshot().Count(static m => m.Message is RunJobCommand) >= expected,
                () => harness.Consumed.Snapshot().Where(static m => m.Message is RunJobCommand).ToList(),
                ct);
            await WaitForCountAsync(
                () => harness.Consumed.Snapshot().Count(static m => m.Message is JobTickEvent) >= expected,
                () => harness.Consumed.Snapshot().Where(static m => m.Message is JobTickEvent).ToList(),
                ct);
        }

        IReadOnlyList<ConsumedMessageRecord> sentTicks = harness.Consumed.Snapshot().Where(static m => m.Message is RunJobCommand).ToList();
        IReadOnlyList<ConsumedMessageRecord> pubTicks = harness.Consumed.Snapshot().Where(static m => m.Message is JobTickEvent).ToList();

        Assert.HasCount(3, sentTicks);
        Assert.HasCount(3, pubTicks);
        Assert.AreEqual(3, sentTicks.Select(static m => m.MessageId).Distinct().Count());
        Assert.AreEqual(3, pubTicks.Select(static m => m.MessageId).Distinct().Count());

        foreach (ConsumedMessageRecord msg in sentTicks)
        {
            Assert.IsNotNull(msg.Envelope);
            Assert.AreEqual("job-send", msg.Envelope.Headers[ServiceBrokerHeaders.RecurringScheduleKey]);
            Assert.AreEqual("acme", msg.Envelope.Headers["x-tenant"]);
            Assert.IsFalse(msg.Envelope.Headers.ContainsKey(ServiceBrokerHeaders.TraceParent), "Template must not replay ambient traceparent.");
            Assert.IsTrue(DateTimeOffset.TryParse(
                msg.Envelope.Headers[ServiceBrokerHeaders.RecurringFireTimeUtc],
                CultureInfo.InvariantCulture,
                DateTimeStyles.RoundtripKind,
                out _));
            Assert.AreEqual(msg.Envelope.SentAt.AddMinutes(15), msg.Envelope.ExpiresAt);
        }
    }

    [TestMethod]
    public async Task StartupDeclarations_ZeroEndpointProducerHost_UpsertsOnStartAndRejectsInvalidConfig()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 4, 1, 0, 0, 0, TimeSpan.Zero));

        // 0-endpoint producer-only host declaring both Send and Publish recurring schedules.
        await using ServiceProvider provider = BuildHarnessProvider(
            fakeTime,
            cfg =>
            {
                cfg.AddRecurringSend(
                    "producer-send",
                    JobsEndpoint,
                    "*/30 * * * *",
                    new RunJobCommand("from-startup-send"));
                cfg.AddRecurringPublish(
                    "producer-pub",
                    "@hourly",
                    new JobTickEvent("from-startup-pub"));
            });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        Assert.AreEqual(0, harness.GetActiveRecurringScheduleCount());

        await harness.StartAsync(ct);
        Assert.AreEqual(2, harness.GetActiveRecurringScheduleCount());

        fakeTime.Advance(TimeSpan.FromMinutes(30));
        fakeTime.Advance(TimeSpan.FromMinutes(30));
        await WaitForCountAsync(
            () => harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand) == 2,
            () => harness.Sent.Snapshot().Where(static m => m.Message is RunJobCommand).ToList(),
            ct);
        await WaitForCountAsync(
            () => harness.Published.Snapshot().Count(static m => m.Message is JobTickEvent) == 1,
            () => harness.Published.Snapshot().Where(static m => m.Message is JobTickEvent).ToList(),
            ct);

        // Fail-fast validation checks.
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildHarnessProvider(fakeTime, cfg =>
            {
                cfg.AddRecurringSend("dup-key", JobsEndpoint, "@hourly", new RunJobCommand("a"));
                cfg.AddRecurringPublish("DUP-KEY", "@daily", new JobTickEvent("b"));
            }));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildHarnessProvider(fakeTime, cfg =>
                cfg.AddRecurringSend("bad/key", JobsEndpoint, "@hourly", new RunJobCommand("a"))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildHarnessProvider(fakeTime, cfg =>
                cfg.AddRecurringSend("bad-cron", JobsEndpoint, "99 99 * * *", new RunJobCommand("a"))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildHarnessProvider(fakeTime, cfg =>
                cfg.AddRecurringSend("bad-tz", JobsEndpoint, "@hourly", new RunJobCommand("a"), opt => opt.TimeZoneId = "No/Such_Zone")));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildHarnessProvider(fakeTime, cfg =>
                cfg.AddRecurringSend("bad-ttl", JobsEndpoint, "@hourly", new RunJobCommand("a"), opt => opt.TimeToLive = TimeSpan.Zero)));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildHarnessProvider(fakeTime, cfg =>
                cfg.AddRecurringSend("bad-hdr", JobsEndpoint, "@hourly", new RunJobCommand("a"), opt => opt.Headers["sb-custom"] = "1")));

        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() =>
            BuildHarnessProvider(
                fakeTime,
                configureHarness: opt => opt.RecurringMisfireGracePeriod = TimeSpan.Zero));
    }

    [TestMethod]
    public async Task PauseTriggerResumeDeleteAndUpsertPausePreservation_WorkAsSpecified()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 5, 1, 12, 0, 0, TimeSpan.Zero));
        await using ServiceProvider provider = BuildHarnessProvider(fakeTime);
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        // Missing keys return false / null.
        Assert.IsFalse(await harness.RecurringScheduler.PauseRecurringAsync("missing-key", ct));
        Assert.IsFalse(await harness.RecurringScheduler.ResumeRecurringAsync("missing-key", ct));
        Assert.IsNull(await harness.RecurringScheduler.TriggerRecurringNowAsync("missing-key", ct));
        Assert.IsFalse(await harness.RecurringScheduler.DeleteRecurringAsync("missing-key", ct));

        await harness.RecurringScheduler.UpsertRecurringSendAsync(
            "lifecycle-job",
            JobsEndpoint,
            "0 * * * *",
            new RunJobCommand("v1"),
            cancellationToken: ct);
        Assert.AreEqual(1, harness.GetActiveRecurringScheduleCount());

        // Pause stops ticks.
        Assert.IsTrue(await harness.RecurringScheduler.PauseRecurringAsync("lifecycle-job", ct));
        Assert.AreEqual(0, harness.GetActiveRecurringScheduleCount());
        fakeTime.Advance(TimeSpan.FromHours(2));
        Assert.AreEqual(0, harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand));

        // Upserting a paused schedule updates payload while preserving IsPaused == true.
        RecurringScheduleHandle updatedPaused = await harness.RecurringScheduler.UpsertRecurringSendAsync(
            "lifecycle-job",
            JobsEndpoint,
            "*/30 * * * *",
            new RunJobCommand("v2"),
            cancellationToken: ct);
        Assert.IsTrue(updatedPaused.IsPaused);
        Assert.IsNull(updatedPaused.NextFireTimeUtc);
        Assert.AreEqual(0, harness.GetActiveRecurringScheduleCount());

        // TriggerNow fires once while paused with v2 payload without unpausing.
        Guid? triggerId = await harness.RecurringScheduler.TriggerRecurringNowAsync("lifecycle-job", ct);
        Assert.IsNotNull(triggerId);
        Assert.AreEqual(0, harness.GetActiveRecurringScheduleCount());
        SentMessageRecord triggered = await WaitForCountAsync(
            () => harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand) == 1,
            () => harness.Sent.Snapshot().Single(static m => m.Message is RunJobCommand),
            ct);
        Assert.AreEqual("v2", ((RunJobCommand)triggered.Message!).Name);
        Assert.AreEqual(triggerId.Value, triggered.MessageId);

        // Resume arms fresh timer on updated CRON (*/30).
        Assert.IsTrue(await harness.RecurringScheduler.ResumeRecurringAsync("lifecycle-job", ct));
        Assert.AreEqual(1, harness.GetActiveRecurringScheduleCount());
        fakeTime.Advance(TimeSpan.FromMinutes(30));
        await WaitForCountAsync(
            () => harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand) == 2,
            () => harness.Sent.Snapshot().Where(static m => m.Message is RunJobCommand).ToList(),
            ct);

        // Delete removes schedule and stops future ticks.
        Assert.IsTrue(await harness.RecurringScheduler.DeleteRecurringAsync("lifecycle-job", ct));
        Assert.AreEqual(0, harness.GetActiveRecurringScheduleCount());
        fakeTime.Advance(TimeSpan.FromHours(2));
        Assert.AreEqual(2, harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand));
    }

    [TestMethod]
    public async Task MisfirePolicies_SkipMissedVsFireOnceIfMissed_UnderBigAdvance()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 10, 0, 0, TimeSpan.Zero));
        await using ServiceProvider provider = BuildHarnessProvider(
            fakeTime,
            configureHarness: opt => opt.RecurringMisfireGracePeriod = TimeSpan.FromSeconds(60));
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.RecurringScheduler.UpsertRecurringSendAsync(
            "skip-job",
            JobsEndpoint,
            "0 * * * *",
            new RunJobCommand("skip-tick"),
            opt => opt.MisfirePolicy = RecurringMisfirePolicy.SkipMissed,
            ct);
        await harness.RecurringScheduler.UpsertRecurringSendAsync(
            "catchup-job",
            JobsEndpoint,
            "0 * * * *",
            new RunJobCommand("catchup-tick"),
            opt => opt.MisfirePolicy = RecurringMisfirePolicy.FireOnceIfMissed,
            ct);

        // Big 5h 5m jump (far exceeding 60s grace): SkipMissed skips, FireOnceIfMissed fires exactly once.
        fakeTime.Advance(TimeSpan.FromHours(5) + TimeSpan.FromMinutes(5));

        await WaitForCountAsync(
            () => harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand) == 1,
            () => harness.Sent.Snapshot().Where(static m => m.Message is RunJobCommand).ToList(),
            ct);
        Assert.AreEqual(0, harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand { Name: "skip-tick" }));
        Assert.AreEqual(1, harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand { Name: "catchup-tick" }));

        // Next on-time tick at 16:00 fires both normally.
        fakeTime.Advance(TimeSpan.FromMinutes(55));
        await WaitForCountAsync(
            () => harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand) == 3,
            () => harness.Sent.Snapshot().Where(static m => m.Message is RunJobCommand).ToList(),
            ct);
        Assert.AreEqual(1, harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand { Name: "skip-tick" }));
        Assert.AreEqual(2, harness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand { Name: "catchup-tick" }));
    }

    [TestMethod]
    public async Task DstTransitions_SpringForwardAndFallBack_FireCorrectlyWithFakeTimeProvider()
    {
        CancellationToken ct = TestContext.CancellationToken;
        // 2026 US DST: Spring forward 2026-03-08 02:00 EST -> 03:00 EDT (07:00 UTC)
        //              Fall back      2026-11-01 02:00 EDT -> 01:00 EST (06:00 UTC)
        var springStart = new DateTimeOffset(2026, 3, 8, 6, 30, 0, TimeSpan.Zero);
        var springFake = new FakeTimeProvider(springStart);
        await using ServiceProvider springProvider = BuildHarnessProvider(springFake);
        ITestHarness springHarness = springProvider.GetRequiredService<ITestHarness>();
        await springHarness.StartAsync(ct);

        RecurringScheduleHandle springHandle = await springHarness.RecurringScheduler.UpsertRecurringSendAsync(
            "dst-spring",
            JobsEndpoint,
            "30 2 * * *",
            new RunJobCommand("spring"),
            opt => opt.TimeZoneId = "America/New_York",
            ct);

        // Skipped 02:30 local time shifts to exact spring-forward transition instant (07:00 UTC).
        Assert.AreEqual(new DateTimeOffset(2026, 3, 8, 7, 0, 0, TimeSpan.Zero), springHandle.NextFireTimeUtc);
        springFake.Advance(TimeSpan.FromMinutes(30));
        await WaitForCountAsync(
            () => springHarness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand) == 1,
            () => springHarness.Sent.Snapshot().Where(static m => m.Message is RunJobCommand).ToList(),
            ct);

        // Fall-back ambiguous 01:30 local time fires exactly once on the first chronological occurrence (05:30 UTC, EDT).
        var fallStart = new DateTimeOffset(2026, 11, 1, 5, 0, 0, TimeSpan.Zero);
        var fallFake = new FakeTimeProvider(fallStart);
        await using ServiceProvider fallProvider = BuildHarnessProvider(fallFake);
        ITestHarness fallHarness = fallProvider.GetRequiredService<ITestHarness>();
        await fallHarness.StartAsync(ct);

        RecurringScheduleHandle fallHandle = await fallHarness.RecurringScheduler.UpsertRecurringSendAsync(
            "dst-fall",
            JobsEndpoint,
            "30 1 * * *",
            new RunJobCommand("fall"),
            opt => opt.TimeZoneId = "America/New_York",
            ct);

        Assert.AreEqual(new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero), fallHandle.NextFireTimeUtc);
        fallFake.Advance(TimeSpan.FromMinutes(30));
        fallFake.Advance(TimeSpan.FromHours(1));
        fallFake.Advance(TimeSpan.FromHours(1));
        fallFake.Advance(TimeSpan.FromMinutes(30));
        Assert.AreEqual(1, fallHarness.Sent.Snapshot().Count(static m => m.Message is RunJobCommand), "Ambiguous fall-back wall time must fire exactly once.");
    }

    private static ServiceProvider BuildHarnessProvider(
        TimeProvider timeProvider,
        Action<ServiceBroker.Net.Client.Configuration.IServiceBrokerClientConfigurator>? configure = null,
        Action<TestHarnessOptions>? configureHarness = null)
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            configure,
            opt =>
            {
                opt.TimeProvider = timeProvider;
                opt.TestTimeout = TimeSpan.FromSeconds(3);
                configureHarness?.Invoke(opt);
            });
        return services.BuildServiceProvider();
    }

    private static async Task<TResult> WaitForCountAsync<TResult>(
        Func<bool> predicate,
        Func<TResult> selector,
        CancellationToken ct)
    {
        var deadline = Stopwatch.StartNew();
        while (!predicate() && deadline.Elapsed < TimeSpan.FromSeconds(3))
        {
            await Task.Delay(TimeSpan.FromMilliseconds(10), ct);
        }

        Assert.IsTrue(predicate(), "Timed out waiting for expected recurring harness observations.");
        return selector();
    }

    private sealed class FakeTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private readonly Lock _lock = new();
        private readonly List<FakeTimer> _timers = [];
        private DateTimeOffset _utcNow = startUtc;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => GetUtcNow().UtcTicks;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_lock)
            {
                return _utcNow;
            }
        }

        public void Advance(TimeSpan delta)
        {
            List<FakeTimer> toFire;
            lock (_lock)
            {
                _utcNow = _utcNow.Add(delta);
                toFire = _timers.Where(t => t.DueAt.HasValue && t.DueAt.Value <= _utcNow).ToList();
                foreach (FakeTimer timer in toFire)
                {
                    timer.ClearSchedule();
                }
            }

            foreach (FakeTimer timer in toFire)
            {
                timer.Invoke();
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new FakeTimer(this, callback, state);
            lock (_lock)
            {
                _timers.Add(timer);
            }

            timer.Change(dueTime, period);
            return timer;
        }

        private void RemoveTimer(FakeTimer timer)
        {
            lock (_lock)
            {
                _timers.Remove(timer);
            }
        }

        private sealed class FakeTimer(FakeTimeProvider owner, TimerCallback callback, object? state) : ITimer
        {
            private bool _disposed;

            public DateTimeOffset? DueAt { get; private set; }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner._lock)
                {
                    if (_disposed)
                    {
                        return false;
                    }

                    DueAt = dueTime == Timeout.InfiniteTimeSpan ? null : owner._utcNow.Add(dueTime);
                    return true;
                }
            }

            public void ClearSchedule() => DueAt = null;

            public void Invoke() => callback(state);

            public void Dispose()
            {
                lock (owner._lock)
                {
                    if (_disposed)
                    {
                        return;
                    }

                    _disposed = true;
                    DueAt = null;
                }

                owner.RemoveTimer(this);
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    [MessageType("urn:message:test:run-job:v1")]
    private sealed record RunJobCommand(string Name);

    [MessageType("urn:message:test:job-tick:v1")]
    private sealed record JobTickEvent(string Name);

    private sealed class JobCommandConsumer : IConsumer<RunJobCommand>
    {
        public Task ConsumeAsync(ConsumeContext<RunJobCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class JobEventConsumer : IConsumer<JobTickEvent>
    {
        public Task ConsumeAsync(ConsumeContext<JobTickEvent> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }
}
