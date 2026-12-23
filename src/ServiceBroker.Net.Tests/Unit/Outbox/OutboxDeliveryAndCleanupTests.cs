using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class OutboxDeliveryAndCleanupTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task OutboxDeliveryService_TransientFailure_RedactsErrorAppliesBackoffReleasesUnattemptedAndRecoversAfterVirtualTimeAdvance()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 8, 1, 10, 0, 0, TimeSpan.Zero));
        bool failSend = true;

        var dispatcher = new RecordingRawTransportDispatcher
        {
            OnSendBatchAsync = (_, _) => failSend
                ? throw new InvalidOperationException("Broker error: Password=TopSecretValue!; token=abcd1234")
                : Task.CompletedTask,
        };

        await using ServiceProvider provider = BuildProvider(
            connection,
            time,
            dispatcher,
            o =>
            {
                o.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(5);
                o.DeliveryRetryMaxDelay = TimeSpan.FromSeconds(30);
                o.DisableDeliveryService = true;
            });
        await EnsureDatabaseCreatedAsync<OutboxTestDbContext>(provider, TestContext.CancellationToken);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            DateTime now = time.GetUtcNow().UtcDateTime;
            db.Set<OutboxMessage>().AddRange(
                CreatePendingMessage(OutboxOperationKind.Send, "orders-queue", now),
                CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, now));
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();

        // 1. Send fails, Publish chunk is unattempted and released.
        Assert.AreEqual(0, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            List<OutboxMessage> rows = await db.Set<OutboxMessage>().OrderBy(m => m.SequenceNumber).ToListAsync(TestContext.CancellationToken);
            Assert.AreEqual(1, rows[0].AttemptCount);
            string lastError = rows[0].LastError ?? throw new AssertFailedException("Expected LastError to be set.");
            Assert.DoesNotContain("TopSecretValue!", lastError);
            Assert.IsNotNull(rows[0].NextAttemptAtUtc);
            Assert.AreEqual(0, rows[1].AttemptCount);
            Assert.IsNull(rows[1].LockId);
        }

        // 2. While Send is backed off, unattempted Publish delivers immediately.
        Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));
        Assert.HasCount(1, dispatcher.PublishBatches);
        Assert.HasCount(0, dispatcher.SendBatches);

        // 3. Advance past max retry delay (beyond jitter ceiling) and recover.
        failSend = false;
        time.Advance(TimeSpan.FromSeconds(31));

        Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));
        Assert.HasCount(1, dispatcher.SendBatches);

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            List<OutboxMessage> rows = await db.Set<OutboxMessage>().OrderBy(m => m.SequenceNumber).ToListAsync(TestContext.CancellationToken);
            Assert.IsTrue(rows.All(static m => m.DeliveredAtUtc is not null && m.LockId is null && m.LockedUntilUtc is null));
        }
    }

    [TestMethod]
    public async Task OutboxDeliveryService_CrashRecovery_ReclaimsExpiredLeasesOnlyAfterLockDuration()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 8, 2, 10, 0, 0, TimeSpan.Zero));
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildProvider(
            connection,
            time,
            dispatcher,
            o =>
            {
                o.LockDuration = TimeSpan.FromSeconds(30);
                o.DisableDeliveryService = true;
            });
        await EnsureDatabaseCreatedAsync<OutboxTestDbContext>(provider, TestContext.CancellationToken);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            db.Set<OutboxMessage>().Add(CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, time.GetUtcNow().UtcDateTime));
            await db.SaveChangesAsync(TestContext.CancellationToken);

            // Worker A claims the row and crashes without marking delivered.
            var store = seedScope.ServiceProvider.GetRequiredService<IOutboxStore>();
            IReadOnlyList<OutboxMessageRecord> claimed = await store.ClaimBatchAsync(
                Guid.CreateVersion7(),
                limit: 10,
                time.GetUtcNow(),
                TimeSpan.FromSeconds(30),
                TestContext.CancellationToken);
            Assert.HasCount(1, claimed);
        }

        var workerB = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();

        // Still inside lease window.
        time.Advance(TimeSpan.FromSeconds(29));
        Assert.AreEqual(0, await workerB.DeliverNextBatchAsync(TestContext.CancellationToken));

        // Past lease window -> Worker B reclaims and delivers.
        time.Advance(TimeSpan.FromSeconds(2));
        Assert.AreEqual(1, await workerB.DeliverNextBatchAsync(TestContext.CancellationToken));
        Assert.HasCount(1, dispatcher.PublishBatches);
    }

    [TestMethod]
    public async Task OutboxDeliveryService_GracefulShutdown_ReleasesUndeliveredClaimedLocks()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        using var stopCts = new CancellationTokenSource();

        var dispatcher = new RecordingRawTransportDispatcher
        {
            OnSendBatchAsync = (_, _) =>
            {
                stopCts.Cancel();
                return Task.FromCanceled(stopCts.Token);
            },
        };

        await using ServiceProvider provider = BuildProvider(
            connection,
            time,
            dispatcher,
            o => o.DisableDeliveryService = true);
        await EnsureDatabaseCreatedAsync<OutboxTestDbContext>(provider, TestContext.CancellationToken);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            DateTime now = time.GetUtcNow().UtcDateTime;
            db.Set<OutboxMessage>().AddRange(
                CreatePendingMessage(OutboxOperationKind.Send, "orders-queue", now),
                CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, now));
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        await Assert.ThrowsAsync<TaskCanceledException>(async () =>
            await delivery.DeliverNextBatchAsync(stopCts.Token));

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        List<OutboxMessage> rows = await verifyDb.Set<OutboxMessage>().ToListAsync(TestContext.CancellationToken);
        Assert.HasCount(2, rows);
        Assert.IsTrue(rows.All(static m => m.LockId is null && m.LockedUntilUtc is null && m.AttemptCount == 0 && m.DeliveredAtUtc is null));
    }

    [TestMethod]
    public async Task InboxCleanupService_WithNullOutboxRetention_PurgesInboxOnlyAndRetainsOutboxRows()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 8, 5, 12, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildProvider(
            connection,
            time,
            dispatcher,
            o =>
            {
                o.DuplicateDetectionWindow = TimeSpan.FromDays(3);
                o.OutboxRetentionWindow = null;
                o.CleanupBatchSize = 2;
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
        await EnsureDatabaseCreatedAsync<OutboxTestDbContext>(provider, TestContext.CancellationToken);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            for (int i = 0; i < 3; i++)
            {
                db.Set<InboxState>().Add(new InboxState
                {
                    MessageId = Guid.CreateVersion7(),
                    EndpointName = "ep",
                    ReceivedAtUtc = startUtc.AddDays(-10).UtcDateTime,
                    ProcessedAtUtc = startUtc.AddDays(-9).UtcDateTime,
                    ConcurrencyToken = Guid.CreateVersion7(),
                });

                OutboxMessage delivered = CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, startUtc.AddDays(-30).UtcDateTime);
                delivered.DeliveredAtUtc = startUtc.AddDays(-29).UtcDateTime;
                db.Set<OutboxMessage>().Add(delivered);
            }

            // Recent inbox row must survive.
            db.Set<InboxState>().Add(new InboxState
            {
                MessageId = Guid.CreateVersion7(),
                EndpointName = "ep",
                ReceivedAtUtc = startUtc.AddHours(-12).UtcDateTime,
                ProcessedAtUtc = startUtc.AddHours(-12).UtcDateTime,
                ConcurrencyToken = Guid.CreateVersion7(),
            });

            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var cleanup = provider.GetRequiredService<InboxCleanupService<OutboxTestDbContext>>();
        (int inboxPurged, int outboxPurged) = await cleanup.PurgeOnceAsync(TestContext.CancellationToken);

        Assert.AreEqual(3, inboxPurged);
        Assert.AreEqual(0, outboxPurged);

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Set<InboxState>().CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(3, await verifyDb.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    [DoNotParallelize]
    public async Task OutboxDeliveryService_LinksDeliveryActivitySpanToCapturedTraceParentAndTraceState()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var stoppedActivities = new ConcurrentQueue<Activity>();

        using var brokerListener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == ServiceBrokerDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => stoppedActivities.Enqueue(activity),
        };
        ActivitySource.AddActivityListener(brokerListener);

        using var originSource = new ActivitySource("ServiceBroker.Net.Tests.Outbox.ActivityLink");
        using var originListener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == originSource.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(originListener);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg => cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.UseBusOutbox();
                o.DisableDeliveryService = true;
            }),
            h => h.TimeProvider = time);

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync<OutboxTestDbContext>(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ActivityTraceId expectedTraceId;
        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var publish = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

            using Activity? origin = originSource.StartActivity("http-request", ActivityKind.Server);
            Assert.IsNotNull(origin);
            origin.TraceStateString = "congo=t61rcWkgMzE";
            expectedTraceId = origin.TraceId;

            await publish.PublishAsync(new Wave3TestEvent("linked"), TestContext.CancellationToken);
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        OutboxMessage persistedRow;
        await using (AsyncServiceScope readScope = provider.CreateAsyncScope())
        {
            var db = readScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            persistedRow = await db.Set<OutboxMessage>().SingleAsync(TestContext.CancellationToken);
        }

        Assert.IsTrue(
            ServiceBrokerDiagnostics.TryParseTraceContext(
                persistedRow.TraceParent,
                persistedRow.TraceState,
                out ActivityContext capturedContext),
            "Persisted OutboxMessage should contain a parseable W3C TraceParent/TraceState.");
        Assert.AreEqual(expectedTraceId, capturedContext.TraceId);
        Assert.AreEqual("congo=t61rcWkgMzE", capturedContext.TraceState);

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));

        Activity? producerSpan = stoppedActivities.FirstOrDefault(a =>
            a.Kind == ActivityKind.Producer
            && a.Links.Any(l =>
                l.Context.TraceId == capturedContext.TraceId
                && l.Context.SpanId == capturedContext.SpanId
                && l.Context.TraceState == "congo=t61rcWkgMzE"));

        Assert.IsNotNull(producerSpan, "Expected Producer delivery activity with ActivityLink matching captured TraceParent and TraceState.");
    }

    [TestMethod]
    public async Task MultiDbContext_IsolatesDeliveryAndCleanupIndependently()
    {
        await using SqliteConnection conn1 = CreateOpenSqliteConnection();
        await using SqliteConnection conn2 = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 8, 10, 12, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);
        var dispatcher = new RecordingRawTransportDispatcher();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(time);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(conn1));
        services.AddDbContext<SecondaryOutboxTestDbContext>(o => o.UseSqlite(conn2));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.QueryMessageLimit = 1;
                o.OutboxRetentionWindow = TimeSpan.FromDays(1);
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
            cfg.AddEntityFrameworkOutbox<SecondaryOutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.QueryMessageLimit = 10;
                o.OutboxRetentionWindow = null;
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync<OutboxTestDbContext>(provider, TestContext.CancellationToken);
        await EnsureDatabaseCreatedAsync<SecondaryOutboxTestDbContext>(provider, TestContext.CancellationToken);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db1 = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var db2 = seedScope.ServiceProvider.GetRequiredService<SecondaryOutboxTestDbContext>();

            db1.Set<OutboxMessage>().AddRange(
                CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, startUtc.AddDays(-5).UtcDateTime),
                CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, startUtc.AddDays(-5).UtcDateTime));
            db2.Set<OutboxMessage>().AddRange(
                CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, startUtc.AddDays(-5).UtcDateTime),
                CreatePendingMessage(OutboxOperationKind.Publish, string.Empty, startUtc.AddDays(-5).UtcDateTime));

            await db1.SaveChangesAsync(TestContext.CancellationToken);
            await db2.SaveChangesAsync(TestContext.CancellationToken);
        }

        var delivery1 = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        var delivery2 = provider.GetRequiredService<OutboxDeliveryService<SecondaryOutboxTestDbContext>>();
        var cleanup1 = provider.GetRequiredService<InboxCleanupService<OutboxTestDbContext>>();
        var cleanup2 = provider.GetRequiredService<InboxCleanupService<SecondaryOutboxTestDbContext>>();

        // db1 respects QueryMessageLimit=1; db2 delivers both at once.
        Assert.AreEqual(1, await delivery1.DeliverNextBatchAsync(TestContext.CancellationToken));
        Assert.AreEqual(2, await delivery2.DeliverNextBatchAsync(TestContext.CancellationToken));

        // Backdate delivered timestamp past db1's 1-day retention.
        time.Advance(TimeSpan.FromDays(2));

        (_, int purged1) = await cleanup1.PurgeOnceAsync(TestContext.CancellationToken);
        (_, int purged2) = await cleanup2.PurgeOnceAsync(TestContext.CancellationToken);

        Assert.AreEqual(1, purged1);
        Assert.AreEqual(0, purged2);

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb1 = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        var verifyDb2 = verifyScope.ServiceProvider.GetRequiredService<SecondaryOutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb1.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(2, await verifyDb2.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    public void ConfigurationValidation_RejectsOutOfRangeOptionBounds()
    {
        Action<IEntityFrameworkOutboxConfigurator>[] invalidConfigs =
        [
            static o => o.QueryDelay = TimeSpan.Zero,
            static o => o.QueryMessageLimit = 0,
            static o => o.QueryMessageLimit = 10_001,
            static o => o.LockDuration = TimeSpan.Zero,
            static o => o.DuplicateDetectionWindow = TimeSpan.Zero,
            static o => o.OutboxRetentionWindow = TimeSpan.FromSeconds(-1),
            static o => o.InboxCleanupInterval = TimeSpan.Zero,
            static o => o.CleanupBatchSize = 0,
            static o => o.CleanupBatchSize = 50_001,
            static o => o.DeliveryRetryBaseDelay = TimeSpan.Zero,
            static o =>
            {
                o.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(5);
                o.DeliveryRetryMaxDelay = TimeSpan.FromSeconds(4);
            },
        ];

        foreach (Action<IEntityFrameworkOutboxConfigurator> configure in invalidConfigs)
        {
            var configurator = new EntityFrameworkOutboxConfigurator();
            configure(configurator);
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(configurator.BuildOptions);
        }
    }

    [TestMethod]
    public void ConfigurationValidation_DuplicateAddEntityFrameworkOutbox_Throws()
    {
        var services = new ServiceCollection();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o => o.UseGenericPolling());
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o => o.UseGenericPolling());
            }));
    }

    [TestMethod]
    public void ConfigurationValidation_DualUseBusOutboxAcrossTwoDbContexts_Throws()
    {
        var services = new ServiceCollection();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                });
                cfg.AddEntityFrameworkOutbox<SecondaryOutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                });
            }));
    }

    [TestMethod]
    public void ConfigurationValidation_InvalidCustomLockStrategy_Throws()
    {
        var nonStrategyServices = new ServiceCollection();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            nonStrategyServices.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o => o.UseLockStrategy<string>());
            }));

        var abstractStrategyServices = new ServiceCollection();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            abstractStrategyServices.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o => o.UseLockStrategy<AbstractOutboxLockStrategy>());
            }));
    }

    [TestMethod]
    public async Task OutboxDeliveryService_StartAsync_MissingEntityMapping_ThrowsConfigurationException()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(new ManualTimeProvider());
        services.AddSingleton<IRawBrokerTransportDispatcher>(new RecordingRawTransportDispatcher());
        services.AddDbContext<UnmappedOutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<UnmappedOutboxTestDbContext>(o =>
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

        var delivery = provider.GetRequiredService<OutboxDeliveryService<UnmappedOutboxTestDbContext>>();
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await delivery.StartAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task InboxCleanupService_PeriodicTimerLoop_TriggersSweepWhenManualTimeAdvances()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 8, 20, 12, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);
        var dispatcher = new RecordingRawTransportDispatcher();
        TimeSpan cleanupInterval = TimeSpan.FromMinutes(15);

        await using ServiceProvider provider = BuildProvider(
            connection,
            time,
            dispatcher,
            o =>
            {
                o.DuplicateDetectionWindow = TimeSpan.FromDays(3);
                o.OutboxRetentionWindow = null;
                o.InboxCleanupInterval = cleanupInterval;
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
        await EnsureDatabaseCreatedAsync<OutboxTestDbContext>(provider, TestContext.CancellationToken);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            db.Set<InboxState>().Add(new InboxState
            {
                MessageId = Guid.CreateVersion7(),
                EndpointName = "timer-ep",
                ReceivedAtUtc = startUtc.AddDays(-5).UtcDateTime,
                ProcessedAtUtc = startUtc.AddDays(-4).UtcDateTime,
                ConcurrencyToken = Guid.CreateVersion7(),
            });
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var cleanup = provider.GetRequiredService<InboxCleanupService<OutboxTestDbContext>>();
        await cleanup.StartAsync(TestContext.CancellationToken);

        try
        {
            // Advance virtual time to fire the PeriodicTimer inside RunLoopAsync.
            time.Advance(cleanupInterval);

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(5));

            int remaining = 1;
            while (remaining > 0 && !timeoutCts.IsCancellationRequested)
            {
                await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
                var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
                remaining = await db.Set<InboxState>().CountAsync(timeoutCts.Token);
                if (remaining > 0)
                {
                    await Task.Delay(25, timeoutCts.Token);
                }
            }

            Assert.AreEqual(0, remaining);
        }
        finally
        {
            await cleanup.StopAsync(TestContext.CancellationToken);
        }
    }

    private abstract class AbstractOutboxLockStrategy : IOutboxLockStrategy
    {
        public abstract Task<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
            DbContext dbContext,
            Guid lockId,
            int limit,
            DateTime nowUtc,
            DateTime lockedUntilUtc,
            CancellationToken cancellationToken = default);
    }

    private sealed class UnmappedOutboxTestDbContext(DbContextOptions<UnmappedOutboxTestDbContext> options) : DbContext(options);

    private static SqliteConnection CreateOpenSqliteConnection()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    private static ServiceProvider BuildProvider(
        SqliteConnection connection,
        TimeProvider timeProvider,
        IRawBrokerTransportDispatcher dispatcher,
        Action<IEntityFrameworkOutboxConfigurator> configureOutbox)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                configureOutbox(o);
            });
        });

        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    private static async Task EnsureDatabaseCreatedAsync<TDbContext>(ServiceProvider provider, CancellationToken cancellationToken)
        where TDbContext : DbContext
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    private static OutboxMessage CreatePendingMessage(OutboxOperationKind kind, string endpointName, DateTime createdAtUtc) => new()
    {
        MessageId = Guid.CreateVersion7(),
        OperationKind = kind,
        EndpointName = endpointName,
        PrimaryMessageType = "urn:message:test:item",
        MessageTypesJson = "[\"urn:message:test:item\"]",
        EnvelopeJsonUtf8 = "{}"u8.ToArray(),
        CreatedAtUtc = createdAtUtc,
    };
}
