using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class OutboxMessageSchedulerTests
{
    private static readonly long[] ChunkSeq0 = [1, 2];
    private static readonly long[] ChunkSeq1 = [3];
    private static readonly long[] ChunkSeq2 = [4];
    private static readonly long[] ChunkSeq3 = [5, 6];
    private static readonly long[] ChunkSeq4 = [7];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task BusOutbox_ScheduleSendPublishAndScheduledEnqueueTime_StageAtomicallyAndRollbackWhenUnsaved()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 9, 1, 10, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg => cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.UseBusOutbox();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            }),
            h => h.TimeProvider = time);

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        // 1. Unsaved scope writes zero rows.
        await using (AsyncServiceScope unsavedScope = provider.CreateAsyncScope())
        {
            var scheduler = unsavedScope.ServiceProvider.GetRequiredService<IMessageScheduler>();
            Assert.IsInstanceOfType<OutboxMessageScheduler<OutboxTestDbContext>>(scheduler);

            await scheduler.ScheduleSendAsync("orders-queue", TimeSpan.FromMinutes(5), new Wave3TestCommand("unsaved-send"), cancellationToken: TestContext.CancellationToken);
            await scheduler.SchedulePublishAsync(TimeSpan.FromMinutes(10), new Wave3TestEvent("unsaved-pub"), cancellationToken: TestContext.CancellationToken);
        }

        await using (AsyncServiceScope checkScope = provider.CreateAsyncScope())
        {
            var db = checkScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
        }

        // 2. Committed scope persists all 4 scheduled rows with ScheduleTokenId + ScheduledEnqueueTimeUtc.
        ScheduledMessageHandle sendHandle;
        ScheduledMessageHandle publishHandle;
        DateTimeOffset explicitSendTime = startUtc.AddMinutes(15);
        DateTimeOffset explicitPublishTime = startUtc.AddMinutes(20);

        await using (AsyncServiceScope committedScope = provider.CreateAsyncScope())
        {
            var db = committedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var scheduler = committedScope.ServiceProvider.GetRequiredService<IMessageScheduler>();
            var sendProvider = committedScope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();
            var publishEndpoint = committedScope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

            sendHandle = await scheduler.ScheduleSendAsync(
                "orders-queue",
                TimeSpan.FromMinutes(5),
                new Wave3TestCommand("sched-send"),
                cancellationToken: TestContext.CancellationToken);

            publishHandle = await scheduler.SchedulePublishAsync(
                TimeSpan.FromMinutes(10),
                new Wave3TestEvent("sched-pub"),
                cancellationToken: TestContext.CancellationToken);

            ISendEndpoint sendEndpoint = await sendProvider.GetSendEndpointAsync("orders-queue", TestContext.CancellationToken);
            await sendEndpoint.SendAsync(
                new Wave3TestCommand("ctx-sched-send"),
                ctx => ctx.ScheduledEnqueueTime = explicitSendTime,
                TestContext.CancellationToken);

            await publishEndpoint.PublishAsync(
                new Wave3TestEvent("ctx-sched-pub"),
                ctx => ctx.ScheduledEnqueueTime = explicitPublishTime,
                TestContext.CancellationToken);

            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        List<OutboxMessage> rows = await verifyDb.Set<OutboxMessage>()
            .OrderBy(m => m.SequenceNumber)
            .ToListAsync(TestContext.CancellationToken);

        Assert.HasCount(4, rows);
        Assert.AreEqual(sendHandle.TokenId, rows[0].ScheduleTokenId);
        Assert.AreEqual(startUtc.AddMinutes(5).UtcDateTime, DateTime.SpecifyKind(rows[0].ScheduledEnqueueTimeUtc!.Value, DateTimeKind.Utc));
        Assert.AreEqual(OutboxOperationKind.Send, rows[0].OperationKind);

        Assert.AreEqual(publishHandle.TokenId, rows[1].ScheduleTokenId);
        Assert.AreEqual(startUtc.AddMinutes(10).UtcDateTime, DateTime.SpecifyKind(rows[1].ScheduledEnqueueTimeUtc!.Value, DateTimeKind.Utc));
        Assert.AreEqual(OutboxOperationKind.Publish, rows[1].OperationKind);

        Assert.IsNotNull(rows[2].ScheduleTokenId);
        Assert.AreNotEqual(Guid.Empty, rows[2].ScheduleTokenId!.Value);
        Assert.AreEqual(explicitSendTime.UtcDateTime, DateTime.SpecifyKind(rows[2].ScheduledEnqueueTimeUtc!.Value, DateTimeKind.Utc));
        Assert.AreEqual(OutboxOperationKind.Send, rows[2].OperationKind);

        Assert.IsNotNull(rows[3].ScheduleTokenId);
        Assert.AreNotEqual(Guid.Empty, rows[3].ScheduleTokenId!.Value);
        Assert.AreEqual(explicitPublishTime.UtcDateTime, DateTime.SpecifyKind(rows[3].ScheduledEnqueueTimeUtc!.Value, DateTimeKind.Utc));
        Assert.AreEqual(OutboxOperationKind.Publish, rows[3].OperationKind);
    }

    [TestMethod]
    public async Task CancelScheduledAsync_HandlesAllThreeLifecycleStagesAndRejectsEmptyOrLockedRows()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 9, 2, 10, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                    o.DisableDeliveryService = true;
                    o.DisableInboxCleanupService = true;
                });
                cfg.ReceiveEndpoint("orders-queue", ep => ep.ConfigureConsumer<NoOpCommandConsumer>());
            },
            h => h.TimeProvider = time);

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        // Stage 1: unsaved entity in DbContext.ChangeTracker is detached and never written to DB.
        await using (AsyncServiceScope stage1Scope = provider.CreateAsyncScope())
        {
            var db = stage1Scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var scheduler = stage1Scope.ServiceProvider.GetRequiredService<IMessageScheduler>();

            Assert.IsFalse(await scheduler.CancelScheduledAsync(Guid.Empty, TestContext.CancellationToken));

            ScheduledMessageHandle unsaved = await scheduler.ScheduleSendAsync(
                "orders-queue",
                TimeSpan.FromMinutes(10),
                new Wave3TestCommand("stage1-cancel"),
                cancellationToken: TestContext.CancellationToken);

            Assert.HasCount(1, db.ChangeTracker.Entries<OutboxMessage>().ToArray());
            Assert.IsTrue(await scheduler.CancelScheduledAsync(unsaved.TokenId, TestContext.CancellationToken));
            Assert.IsEmpty(db.ChangeTracker.Entries<OutboxMessage>().ToArray());

            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        await using (AsyncServiceScope verifyStage1 = provider.CreateAsyncScope())
        {
            var db = verifyStage1.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
        }

        // Stage 2: committed, pending, unlocked row is cancelled in OutboxMessages and never dispatched.
        ScheduledMessageHandle stage2Handle;
        await using (AsyncServiceScope seedStage2 = provider.CreateAsyncScope())
        {
            var db = seedStage2.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var scheduler = seedStage2.ServiceProvider.GetRequiredService<IMessageScheduler>();
            stage2Handle = await scheduler.ScheduleSendAsync(
                "orders-queue",
                TimeSpan.FromMinutes(10),
                new Wave3TestCommand("stage2-cancel"),
                cancellationToken: TestContext.CancellationToken);
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        await using (AsyncServiceScope cancelStage2 = provider.CreateAsyncScope())
        {
            var scheduler = cancelStage2.ServiceProvider.GetRequiredService<IMessageScheduler>();
            Assert.IsTrue(await scheduler.CancelScheduledAsync(stage2Handle.TokenId, TestContext.CancellationToken));
            // Second cancel returns false (no longer pending, and not on broker).
            Assert.IsFalse(await scheduler.CancelScheduledAsync(stage2Handle.TokenId, TestContext.CancellationToken));
        }

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        Assert.AreEqual(0, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));

        // Active lease cannot be cancelled via TryCancelScheduledAsync.
        var lockedToken = Guid.CreateVersion7();
        await using (AsyncServiceScope lockedScope = provider.CreateAsyncScope())
        {
            var db = lockedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            db.Set<OutboxMessage>().Add(new OutboxMessage
            {
                MessageId = Guid.CreateVersion7(),
                OperationKind = OutboxOperationKind.Send,
                EndpointName = "orders-queue",
                PrimaryMessageType = "urn:message:test:item",
                MessageTypesJson = "[\"urn:message:test:item\"]",
                EnvelopeJsonUtf8 = "{}"u8.ToArray(),
                CreatedAtUtc = startUtc.UtcDateTime,
                ScheduleTokenId = lockedToken,
                ScheduledEnqueueTimeUtc = startUtc.AddMinutes(5).UtcDateTime,
                LockId = Guid.CreateVersion7(),
                LockedUntilUtc = startUtc.AddMinutes(1).UtcDateTime,
            });
            await db.SaveChangesAsync(TestContext.CancellationToken);

            var store = lockedScope.ServiceProvider.GetRequiredService<IOutboxStore>();
            Assert.IsFalse(await store.TryCancelScheduledAsync(lockedToken, startUtc, TestContext.CancellationToken));
        }

        // Stage 3: already delivered to broker -> delegates to IBus.CancelScheduledAsync and cancels timer.
        ScheduledMessageHandle stage3Handle;
        await using (AsyncServiceScope seedStage3 = provider.CreateAsyncScope())
        {
            var db = seedStage3.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var scheduler = seedStage3.ServiceProvider.GetRequiredService<IMessageScheduler>();
            stage3Handle = await scheduler.ScheduleSendAsync(
                "orders-queue",
                TimeSpan.FromMinutes(15),
                new Wave3TestCommand("stage3-cancel"),
                cancellationToken: TestContext.CancellationToken);
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, harness.GetPendingScheduledMessageCount());

        await using (AsyncServiceScope cancelStage3 = provider.CreateAsyncScope())
        {
            var scheduler = cancelStage3.ServiceProvider.GetRequiredService<IMessageScheduler>();
            Assert.IsTrue(await scheduler.CancelScheduledAsync(stage3Handle.TokenId, TestContext.CancellationToken));
            Assert.IsFalse(await scheduler.CancelScheduledAsync(stage3Handle.TokenId, TestContext.CancellationToken));
        }

        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
    }

    [TestMethod]
    public void OutboxDeliveryBatcher_IsolatesScheduledRowsIntoSingleItemChunksWhileKeepingImmediateBatchesIntact()
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        OutboxMessageRecord[] records =
        [
            CreateRecord(1, OutboxOperationKind.Send, 20, scheduledAt: null),
            CreateRecord(2, OutboxOperationKind.Send, 20, scheduledAt: null),
            CreateRecord(3, OutboxOperationKind.Send, 20, scheduledAt: now.AddMinutes(5)),
            CreateRecord(4, OutboxOperationKind.Publish, 20, scheduledAt: now.AddMinutes(6)),
            CreateRecord(5, OutboxOperationKind.Publish, 20, scheduledAt: null),
            CreateRecord(6, OutboxOperationKind.Publish, 20, scheduledAt: null),
            CreateRecord(7, OutboxOperationKind.Publish, 20, scheduledAt: now.AddMinutes(7)),
        ];

        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> chunks =
            OutboxDeliveryBatcher.BuildChunks(records, maxBatchPayloadBytes: 1024);

        Assert.HasCount(5, chunks);
        CollectionAssert.AreEqual(ChunkSeq0, chunks[0].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(ChunkSeq1, chunks[1].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(ChunkSeq2, chunks[2].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(ChunkSeq3, chunks[3].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(ChunkSeq4, chunks[4].Select(static m => m.SequenceNumber).ToArray());
    }

    [TestMethod]
    public async Task OutboxDeliveryService_DispatchesScheduledRowsViaScheduleRawAsyncAndImmediateRowsViaBatchMethods()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 9, 3, 10, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);
        var dispatcher = new RecordingRawTransportDispatcher();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(time);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        Guid sendToken = Guid.CreateVersion7();
        Guid pubToken = Guid.CreateVersion7();

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            db.Set<OutboxMessage>().AddRange(
                CreateEntity(OutboxOperationKind.Send, "orders-queue", startUtc.UtcDateTime, null, null),
                CreateEntity(OutboxOperationKind.Send, "orders-queue", startUtc.UtcDateTime, null, null),
                CreateEntity(OutboxOperationKind.Send, "orders-queue", startUtc.UtcDateTime, sendToken, startUtc.AddMinutes(5).UtcDateTime),
                CreateEntity(OutboxOperationKind.Publish, string.Empty, startUtc.UtcDateTime, pubToken, startUtc.AddMinutes(10).UtcDateTime),
                CreateEntity(OutboxOperationKind.Publish, string.Empty, startUtc.UtcDateTime, null, null));
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        int delivered = await delivery.DeliverNextBatchAsync(TestContext.CancellationToken);

        Assert.AreEqual(5, delivered);
        Assert.HasCount(1, dispatcher.SendBatches);
        Assert.HasCount(2, dispatcher.SendBatches[0]);
        Assert.HasCount(1, dispatcher.PublishBatches);
        Assert.HasCount(1, dispatcher.PublishBatches[0]);
        Assert.HasCount(2, dispatcher.ScheduledMessages);

        Assert.AreEqual(sendToken, dispatcher.ScheduledMessages[0].ScheduleTokenId);
        Assert.AreEqual(BrokerOutgoingOperationKind.Send, dispatcher.ScheduledMessages[0].OperationKind);
        Assert.AreEqual("orders-queue", dispatcher.ScheduledMessages[0].EndpointName);
        Assert.AreEqual(startUtc.AddMinutes(5), dispatcher.ScheduledMessages[0].ScheduledEnqueueTimeUtc);

        Assert.AreEqual(pubToken, dispatcher.ScheduledMessages[1].ScheduleTokenId);
        Assert.AreEqual(BrokerOutgoingOperationKind.Publish, dispatcher.ScheduledMessages[1].OperationKind);
        Assert.AreEqual(string.Empty, dispatcher.ScheduledMessages[1].EndpointName);
        Assert.AreEqual(startUtc.AddMinutes(10), dispatcher.ScheduledMessages[1].ScheduledEnqueueTimeUtc);
    }

    [TestMethod]
    public async Task ConsumerInbox_CapturesScheduledMessagesAtomicallyAndSupportsSameAttemptCancel()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 9, 4, 10, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                    o.DisableDeliveryService = true;
                    o.DisableInboxCleanupService = true;
                });
                cfg.ReceiveEndpoint("inbox-sched-ep", ep =>
                {
                    ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                    ep.ConfigureConsumer<SchedulingInboxConsumer>();
                });
            },
            h =>
            {
                h.TimeProvider = time;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(150);
            });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("inbox-sched-ep", TestContext.CancellationToken);
        await endpoint.SendAsync(new TriggerInboxScheduling("order-77"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.GetConsumerHarness<SchedulingInboxConsumer>().Consumed.AnyAsync<TriggerInboxScheduling>(
            m => m.OrderId == "order-77",
            TestContext.CancellationToken));

        // Zero timers created on broker directly because OutboxDeliveryService is disabled.
        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, await db.Orders.CountAsync(TestContext.CancellationToken));

        // 4 scheduled operations attempted, 1 cancelled inside same attempt -> exactly 3 persisted.
        List<OutboxMessage> rows = await db.Set<OutboxMessage>()
            .OrderBy(m => m.SequenceNumber)
            .ToListAsync(TestContext.CancellationToken);

        Assert.HasCount(3, rows);
        Assert.IsTrue(rows.All(static m => m.ScheduleTokenId is not null && m.ScheduledEnqueueTimeUtc is not null));
        Assert.IsTrue(rows.All(static m => m.InboxEndpointName == "inbox-sched-ep" && m.InboxMessageId is not null));
        Assert.AreEqual(OutboxOperationKind.Send, rows[0].OperationKind);
        Assert.AreEqual("keep-send", rows[0].EndpointName);
        Assert.AreEqual(OutboxOperationKind.Publish, rows[1].OperationKind);
        Assert.AreEqual(OutboxOperationKind.Send, rows[2].OperationKind);
        Assert.AreEqual("ctx-send", rows[2].EndpointName);
    }

    [TestMethod]
    [DoNotParallelize]
    public async Task RawBrokerTransportDispatcher_ScheduleRawAsync_ValidatesEmitsActivityAndMetrics()
    {
        var stoppedActivities = new List<Activity>();
        long scheduledMetricCount = 0;

        using var activityListener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == ServiceBrokerDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => stoppedActivities.Add(activity),
        };
        ActivitySource.AddActivityListener(activityListener);

        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.messages.scheduled")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, _, _) =>
            Interlocked.Add(ref scheduledMetricCount, measurement));
        meterListener.Start();

        var time = new ManualTimeProvider(new DateTimeOffset(2026, 9, 5, 10, 0, 0, TimeSpan.Zero));
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(configureHarness: h => h.TimeProvider = time);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        var preparer = provider.GetRequiredService<IBrokerEnvelopePreparer>();
        var dispatcher = provider.GetRequiredService<IRawBrokerTransportDispatcher>();
        var sink = new CapturingSink();

        using var originSource = new ActivitySource("ServiceBroker.Net.Tests.ScheduleRaw");
        using var originListener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == originSource.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(originListener);

        ActivityTraceId expectedTraceId;
        using (Activity? origin = originSource.StartActivity("origin-sched", ActivityKind.Internal))
        {
            expectedTraceId = origin!.TraceId;
            await preparer.PrepareScheduleSendAsync(
                "sched-target",
                time.GetUtcNow().AddMinutes(5),
                new Wave3TestCommand("raw-sched"),
                configure: null,
                activeScopeProvider: null,
                sink,
                TestContext.CancellationToken);
        }

        PreparedOutgoingEnvelope envelope = sink.Envelopes.Single();
        await dispatcher.ScheduleRawAsync(envelope, TestContext.CancellationToken);

        Assert.AreEqual(1, harness.GetPendingScheduledMessageCount());
        Assert.IsGreaterThanOrEqualTo(1, Interlocked.Read(ref scheduledMetricCount));

        Activity scheduleActivity = stoppedActivities.Single(static a =>
            a.Kind == ActivityKind.Producer && a.OperationName == "schedule sched-target");
        Assert.AreEqual(
            envelope.ScheduleTokenId!.Value.ToString("D"),
            scheduleActivity.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerScheduleTokenId));
        Assert.IsTrue(scheduleActivity.Links.Any(l => l.Context.TraceId == expectedTraceId));

        await Assert.ThrowsExactlyAsync<ArgumentException>(async () =>
            await dispatcher.ScheduleRawAsync(
                envelope with { ScheduleTokenId = null },
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentException>(async () =>
            await dispatcher.ScheduleRawAsync(
                envelope with { ScheduledEnqueueTimeUtc = null },
                TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task EnvelopePreparer_ScheduleMethods_ThrowWhenShortCircuitedAndLeavePastDelayImmediate()
    {
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 9, 6, 10, 0, 0, TimeSpan.Zero));
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddSendFilter<DropCommandFilter>();
                cfg.AddPublishFilter<DropEventFilter>();
            },
            h => h.TimeProvider = time);

        await using ServiceProvider provider = services.BuildServiceProvider();
        var preparer = provider.GetRequiredService<IBrokerEnvelopePreparer>();
        var sink = new CapturingSink();

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(async () =>
            await preparer.PrepareScheduleSendAsync(
                "orders",
                time.GetUtcNow().AddMinutes(5),
                new Wave3TestCommand("drop-me"),
                configure: null,
                activeScopeProvider: null,
                sink,
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(async () =>
            await preparer.PrepareSchedulePublishAsync(
                time.GetUtcNow().AddMinutes(5),
                new Wave3TestEvent("drop-me"),
                configure: null,
                activeScopeProvider: null,
                sink,
                TestContext.CancellationToken));

        ScheduledMessageHandle pastHandle = await preparer.PrepareScheduleSendAsync(
            "orders",
            time.GetUtcNow().AddMinutes(-1),
            new Wave3TestCommand("immediate"),
            configure: null,
            activeScopeProvider: null,
            sink,
            TestContext.CancellationToken);

        Assert.AreEqual(time.GetUtcNow(), pastHandle.ScheduledEnqueueTimeUtc);
        PreparedOutgoingEnvelope captured = sink.Envelopes.Single();
        Assert.IsNull(captured.ScheduleTokenId);
        Assert.IsNull(captured.ScheduledEnqueueTimeUtc);
    }

    private static SqliteConnection CreateOpenSqliteConnection()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    private static async Task EnsureDatabaseCreatedAsync(ServiceProvider provider, CancellationToken cancellationToken)
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    private static OutboxMessageRecord CreateRecord(
        long sequenceNumber,
        OutboxOperationKind kind,
        int payloadLength,
        DateTimeOffset? scheduledAt) =>
        new(
            SequenceNumber: sequenceNumber,
            MessageId: Guid.CreateVersion7(),
            OutboxId: null,
            InboxMessageId: null,
            InboxEndpointName: null,
            OperationKind: kind,
            EndpointName: kind == OutboxOperationKind.Send ? "orders-queue" : string.Empty,
            PartitionKey: null,
            PrimaryMessageType: "urn:message:test:item",
            MessageTypes: ["urn:message:test:item"],
            EnvelopeJsonUtf8: new byte[payloadLength],
            CreatedAtUtc: DateTimeOffset.UtcNow,
            ScheduleTokenId: scheduledAt is null ? null : Guid.CreateVersion7(),
            ScheduledEnqueueTimeUtc: scheduledAt);

    private static OutboxMessage CreateEntity(
        OutboxOperationKind kind,
        string endpointName,
        DateTime createdAtUtc,
        Guid? scheduleTokenId,
        DateTime? scheduledEnqueueTimeUtc) => new()
        {
            MessageId = Guid.CreateVersion7(),
            OperationKind = kind,
            EndpointName = endpointName,
            PrimaryMessageType = "urn:message:test:item",
            MessageTypesJson = "[\"urn:message:test:item\"]",
            EnvelopeJsonUtf8 = "{}"u8.ToArray(),
            CreatedAtUtc = createdAtUtc,
            ScheduleTokenId = scheduleTokenId,
            ScheduledEnqueueTimeUtc = scheduledEnqueueTimeUtc,
        };

    private sealed record TriggerInboxScheduling(string OrderId);

    private sealed class NoOpCommandConsumer : IConsumer<Wave3TestCommand>
    {
        public Task ConsumeAsync(ConsumeContext<Wave3TestCommand> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class SchedulingInboxConsumer(OutboxTestDbContext dbContext, TimeProvider timeProvider) : IConsumer<TriggerInboxScheduling>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerInboxScheduling> context, CancellationToken cancellationToken)
        {
            dbContext.Orders.Add(new TestOrderEntity { OrderNumber = context.Message.OrderId });

            _ = await context.ScheduleSendAsync(
                "keep-send",
                TimeSpan.FromMinutes(5),
                new Wave3TestCommand("keep"),
                cancellationToken: cancellationToken);

            ScheduledMessageHandle cancelled = await context.ScheduleSendAsync(
                "drop-send",
                TimeSpan.FromMinutes(5),
                new Wave3TestCommand("cancel-me"),
                cancellationToken: cancellationToken);

            Assert.IsTrue(await context.CancelScheduledAsync(cancelled.TokenId, cancellationToken));
            Assert.IsFalse(await context.CancelScheduledAsync(cancelled.TokenId, cancellationToken));

            _ = await context.SchedulePublishAsync(
                TimeSpan.FromMinutes(10),
                new Wave3TestEvent("keep-pub"),
                cancellationToken: cancellationToken);

            ISendEndpoint ctxEndpoint = await context.GetSendEndpointAsync("ctx-send", cancellationToken);
            await ctxEndpoint.SendAsync(
                new Wave3TestCommand("via-send-context"),
                ctx => ctx.ScheduledEnqueueTime = timeProvider.GetUtcNow().AddMinutes(15),
                cancellationToken);
        }
    }

    private sealed class CapturingSink : IBrokerOutgoingSink
    {
        public List<PreparedOutgoingEnvelope> Envelopes { get; } = [];

        public ValueTask CaptureAsync(PreparedOutgoingEnvelope envelope, CancellationToken cancellationToken = default)
        {
            Envelopes.Add(envelope);
            return ValueTask.CompletedTask;
        }

        public bool TryRemoveScheduled(Guid tokenId)
        {
            int idx = Envelopes.FindIndex(e => e.ScheduleTokenId == tokenId);
            if (idx < 0)
            {
                return false;
            }

            Envelopes.RemoveAt(idx);
            return true;
        }
    }

    private sealed class DropCommandFilter : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            context is SendContext<Wave3TestCommand> { Message.Payload: "drop-me" }
                ? Task.CompletedTask
                : next(context, cancellationToken);
    }

    private sealed class DropEventFilter : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            context is PublishContext<Wave3TestEvent> { Message.Name: "drop-me" }
                ? Task.CompletedTask
                : next(context, cancellationToken);
    }
}
