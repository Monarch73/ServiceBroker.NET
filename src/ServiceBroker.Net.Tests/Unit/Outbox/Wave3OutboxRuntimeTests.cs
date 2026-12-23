using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Wave3OutboxRuntimeTests
{
    [TestMethod]
    public async Task OutboxDeliverySignal_NotifyBeforeWait_ReturnsImmediately()
    {
        var signal = new OutboxDeliverySignal<OutboxTestDbContext>();
        var time = new ManualTimeProvider();

        signal.Notify();
        await signal.WaitAsync(TimeSpan.FromMinutes(10), time);
    }

    [TestMethod]
    public async Task OutboxDeliverySignal_WaitWithVirtualTimeProvider_WakesOnAdvance()
    {
        var signal = new OutboxDeliverySignal<OutboxTestDbContext>();
        var time = new ManualTimeProvider();
        TimeSpan delay = TimeSpan.FromSeconds(15);

        Task waitTask = signal.WaitAsync(delay, time);
        await time.WaitForOneShotTimerAsync(delay);

        Assert.IsFalse(waitTask.IsCompleted);

        time.Advance(TimeSpan.FromSeconds(14));
        Assert.IsFalse(waitTask.IsCompleted);

        time.Advance(TimeSpan.FromSeconds(1));
        await waitTask;
    }

    [TestMethod]
    public async Task OutboxDeliverySignal_NotifyDuringWait_WakesImmediately()
    {
        var signal = new OutboxDeliverySignal<OutboxTestDbContext>();
        var time = new ManualTimeProvider();
        TimeSpan delay = TimeSpan.FromMinutes(5);

        Task waitTask = signal.WaitAsync(delay, time);
        await time.WaitForOneShotTimerAsync(delay);

        signal.Notify();
        await waitTask;
    }

    [TestMethod]
    public async Task OutboxDeliverySignal_CanceledToken_ThrowsOperationCanceledException()
    {
        var signal = new OutboxDeliverySignal<OutboxTestDbContext>();
        var time = new ManualTimeProvider();
        using var cts = new CancellationTokenSource();

        Task waitTask = signal.WaitAsync(TimeSpan.FromMinutes(1), time, cts.Token);
        await time.WaitForOneShotTimerAsync(TimeSpan.FromMinutes(1));
        await cts.CancelAsync();

        await Assert.ThrowsAsync<OperationCanceledException>(async () => await waitTask);
    }

    [TestMethod]
    public void OutboxDeliveryBatcher_SortsGroupsByKindAndEnforcesMaxPayloadBytes()
    {
        OutboxMessageRecord r3 = CreateRecord(3, OutboxOperationKind.Send, 60);
        OutboxMessageRecord r1 = CreateRecord(1, OutboxOperationKind.Send, 60);
        OutboxMessageRecord r2 = CreateRecord(2, OutboxOperationKind.Send, 50);
        OutboxMessageRecord r4 = CreateRecord(4, OutboxOperationKind.Publish, 40);
        OutboxMessageRecord r5 = CreateRecord(5, OutboxOperationKind.Publish, 40);
        OutboxMessageRecord r6 = CreateRecord(6, OutboxOperationKind.Send, 150);

        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> chunks =
            OutboxDeliveryBatcher.BuildChunks([r3, r1, r2, r4, r5, r6], maxBatchPayloadBytes: 100);

        Assert.HasCount(5, chunks);
        CollectionAssert.AreEqual(new long[] { 1 }, chunks[0].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(new long[] { 2 }, chunks[1].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(new long[] { 3 }, chunks[2].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(new long[] { 4, 5 }, chunks[3].Select(static m => m.SequenceNumber).ToArray());
        CollectionAssert.AreEqual(new long[] { 6 }, chunks[4].Select(static m => m.SequenceNumber).ToArray());
    }

    [TestMethod]
    public void ComputeBackoffDelay_RespectsExponentialGrowthCapAndJitterBounds()
    {
        TimeSpan baseDelay = TimeSpan.FromSeconds(1);
        TimeSpan maxDelay = TimeSpan.FromSeconds(30);

        TimeSpan attempt1Low = OutboxDeliveryService<OutboxTestDbContext>.ComputeBackoffDelay(1, baseDelay, maxDelay, 0.85);
        TimeSpan attempt1High = OutboxDeliveryService<OutboxTestDbContext>.ComputeBackoffDelay(1, baseDelay, maxDelay, 1.15);
        TimeSpan attempt3 = OutboxDeliveryService<OutboxTestDbContext>.ComputeBackoffDelay(3, baseDelay, maxDelay, 1.0);
        TimeSpan attempt20 = OutboxDeliveryService<OutboxTestDbContext>.ComputeBackoffDelay(20, baseDelay, maxDelay, 1.15);

        Assert.AreEqual(TimeSpan.FromMilliseconds(850), attempt1Low);
        Assert.AreEqual(TimeSpan.FromMilliseconds(1150), attempt1High);
        Assert.AreEqual(TimeSpan.FromSeconds(4), attempt3);
        Assert.AreEqual(maxDelay, attempt20);
    }

    [TestMethod]
    public void AddEntityFrameworkOutbox_InvalidCustomLockStrategy_ThrowsConfigurationException()
    {
        var services = new ServiceCollection();

        Assert.Throws<ServiceBrokerConfigurationException>(() =>
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o => o.UseLockStrategy<string>());
            }));
    }

    [TestMethod]
    public void AddEntityFrameworkOutbox_DuplicateRegistrationForSameDbContext_ThrowsConfigurationException()
    {
        var services = new ServiceCollection();

        Assert.Throws<ServiceBrokerConfigurationException>(() =>
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>();
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>();
            }));
    }

    [TestMethod]
    public void AddEntityFrameworkOutbox_TwoDbContextsWithUseBusOutbox_ThrowsConfigurationException()
    {
        var services = new ServiceCollection();

        Assert.Throws<ServiceBrokerConfigurationException>(() =>
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o => o.UseBusOutbox());
                cfg.AddEntityFrameworkOutbox<SecondaryOutboxTestDbContext>(o => o.UseBusOutbox());
            }));
    }

    [TestMethod]
    public async Task AddEntityFrameworkOutbox_MultipleDbContextsWithDifferentStrategies_DoNotCollideAndRespectDisableFlags()
    {
        await using SqliteConnection conn1 = CreateOpenSqliteConnection();
        await using SqliteConnection conn2 = CreateOpenSqliteConnection();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(conn1));
        services.AddDbContext<SecondaryOutboxTestDbContext>(o => o.UseSqlite(conn2));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseLockStrategy<Wave3TestCustomLockStrategy>();
                o.UseBusOutbox();
            });
            cfg.AddEntityFrameworkOutbox<SecondaryOutboxTestDbContext>(o =>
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

        var primaryDelivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        var primaryCleanup = provider.GetRequiredService<InboxCleanupService<OutboxTestDbContext>>();
        var secondaryDelivery = provider.GetRequiredService<OutboxDeliveryService<SecondaryOutboxTestDbContext>>();
        var secondaryCleanup = provider.GetRequiredService<InboxCleanupService<SecondaryOutboxTestDbContext>>();
        var deliveryInterface = provider.GetRequiredService<IOutboxDeliveryService>();

        IHostedService[] hostedServices = [.. provider.GetServices<IHostedService>()];

        Assert.AreSame(primaryDelivery, deliveryInterface);
        Assert.IsTrue(hostedServices.Contains(primaryDelivery));
        Assert.IsTrue(hostedServices.Contains(primaryCleanup));
        Assert.IsFalse(hostedServices.Contains(secondaryDelivery));
        Assert.IsFalse(hostedServices.Contains(secondaryCleanup));

        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        Assert.IsInstanceOfType<OutboxPublishEndpoint<OutboxTestDbContext>>(scope.ServiceProvider.GetRequiredService<IPublishEndpoint>());
        Assert.IsInstanceOfType<OutboxSendEndpointProvider<OutboxTestDbContext>>(scope.ServiceProvider.GetRequiredService<ISendEndpointProvider>());
        Assert.IsNotInstanceOfType<OutboxPublishEndpoint<OutboxTestDbContext>>(provider.GetRequiredService<IBus>());
    }

    [TestMethod]
    public async Task OutboxDeliveryService_StartAsync_WithUnconfiguredModel_ThrowsWithoutOpeningConnection()
    {
        await using var closedConnection = new SqliteConnection("Data Source=:memory:");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<UnconfiguredOutboxTestDbContext>(o => o.UseSqlite(closedConnection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<UnconfiguredOutboxTestDbContext>();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        var service = provider.GetRequiredService<OutboxDeliveryService<UnconfiguredOutboxTestDbContext>>();

        await Assert.ThrowsAsync<ServiceBrokerConfigurationException>(async () => await service.StartAsync());
        Assert.AreEqual(System.Data.ConnectionState.Closed, closedConnection.State);
    }

    [TestMethod]
    public async Task BusOutbox_StagesMessagesAtomicallyAndDeliversWithoutResendingUncommittedRows()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildTestProvider(connection, time, dispatcher, useBusOutbox: true);
        await EnsureCreatedAsync(provider);

        // Uncommitted scope writes zero rows.
        await using (AsyncServiceScope uncommittedScope = provider.CreateAsyncScope())
        {
            var db = uncommittedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var publish = uncommittedScope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            var sendProvider = uncommittedScope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();

            db.Orders.Add(new TestOrderEntity { OrderNumber = "ORD-UNCOMMITTED" });
            await publish.PublishAsync(new Wave3TestEvent("uncommitted"));
            ISendEndpoint sendEndpoint = await sendProvider.GetSendEndpointAsync("orders-queue");
            await sendEndpoint.SendAsync(new Wave3TestCommand("uncommitted"));
        }

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(0, await db.Orders.CountAsync());
            Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync());
        }

        // Committed scope persists domain row + outbox rows together.
        await using (AsyncServiceScope committedScope = provider.CreateAsyncScope())
        {
            var db = committedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var publish = committedScope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            var sendProvider = committedScope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();

            db.Orders.Add(new TestOrderEntity { OrderNumber = "ORD-1" });
            await publish.PublishAsync(new Wave3TestEvent("created"));
            ISendEndpoint sendEndpoint = await sendProvider.GetSendEndpointAsync("orders-queue");
            await sendEndpoint.SendAsync(new Wave3TestCommand("fulfill"));
            await db.SaveChangesAsync();
        }

        var deliveryService = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        int delivered = await deliveryService.DeliverNextBatchAsync();

        Assert.AreEqual(2, delivered);
        Assert.HasCount(1, dispatcher.PublishBatches);
        Assert.HasCount(1, dispatcher.SendBatches);
        Assert.AreEqual("orders-queue", dispatcher.SendBatches[0][0].EndpointName);

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(1, await db.Orders.CountAsync());
            List<OutboxMessage> rows = await db.Set<OutboxMessage>().OrderBy(m => m.SequenceNumber).ToListAsync();
            Assert.HasCount(2, rows);
            Assert.IsTrue(rows.All(m => m.DeliveredAtUtc is not null && m.LockId is null && m.OutboxId is not null));
            Assert.AreEqual(rows[0].OutboxId, rows[1].OutboxId);
        }
    }

    [TestMethod]
    public async Task OutboxDeliveryService_OnFailure_ScrubsErrorAppliesBackoffAndReleasesUnattemptedLocks()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var dispatcher = new RecordingRawTransportDispatcher
        {
            OnSendBatchAsync = static (_, _) =>
                throw new InvalidOperationException(
                    "Connection failed: Password=SuperSecretPassword123; " + new string('x', 2500)),
        };

        await using ServiceProvider provider = BuildTestProvider(connection, time, dispatcher, useBusOutbox: false);
        await EnsureCreatedAsync(provider);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var buffer = seedScope.ServiceProvider.GetRequiredService<EfCoreOutboxMessageBuffer<OutboxTestDbContext>>();
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            await buffer.EnqueueAsync(CreateRecord(0, OutboxOperationKind.Send, 16));
            await buffer.EnqueueAsync(CreateRecord(0, OutboxOperationKind.Publish, 16));
            await db.SaveChangesAsync();
        }

        var deliveryService = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        int delivered = await deliveryService.DeliverNextBatchAsync();

        Assert.AreEqual(0, delivered);

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            List<OutboxMessage> rows = await db.Set<OutboxMessage>().OrderBy(m => m.SequenceNumber).ToListAsync();
            Assert.HasCount(2, rows);

            OutboxMessage failed = rows[0];
            OutboxMessage unattempted = rows[1];

            Assert.AreEqual(1, failed.AttemptCount);
            Assert.IsNull(failed.LockId);
            Assert.IsNull(failed.LockedUntilUtc);
            Assert.IsNotNull(failed.NextAttemptAtUtc);
            Assert.IsTrue(failed.NextAttemptAtUtc > time.GetUtcNow().UtcDateTime);
            Assert.IsNotNull(failed.LastError);
            Assert.DoesNotContain("SuperSecretPassword123", failed.LastError);
            Assert.IsLessThanOrEqualTo(OutboxMessageEntityTypeConfiguration.LastErrorMaxLength, failed.LastError.Length);

            Assert.AreEqual(0, unattempted.AttemptCount);
            Assert.IsNull(unattempted.LockId);
            Assert.IsNull(unattempted.LockedUntilUtc);
            Assert.IsNull(unattempted.NextAttemptAtUtc);
        }
    }

    [TestMethod]
    public async Task OutboxDeliveryService_OnCancellation_ReleasesLocksUsingBoundedCleanupToken()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        using var cts = new CancellationTokenSource();
        var dispatcher = new RecordingRawTransportDispatcher
        {
            OnSendBatchAsync = (_, _) =>
            {
                cts.Cancel();
                return Task.FromCanceled(cts.Token);
            },
        };

        await using ServiceProvider provider = BuildTestProvider(connection, time, dispatcher, useBusOutbox: false);
        await EnsureCreatedAsync(provider);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var buffer = seedScope.ServiceProvider.GetRequiredService<EfCoreOutboxMessageBuffer<OutboxTestDbContext>>();
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            await buffer.EnqueueAsync(CreateRecord(0, OutboxOperationKind.Send, 16));
            await db.SaveChangesAsync();
        }

        var deliveryService = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        await Assert.ThrowsAsync<TaskCanceledException>(async () => await deliveryService.DeliverNextBatchAsync(cts.Token));

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        OutboxMessage row = await verifyDb.Set<OutboxMessage>().SingleAsync();
        Assert.IsNull(row.LockId);
        Assert.IsNull(row.LockedUntilUtc);
        Assert.AreEqual(0, row.AttemptCount);
    }

    [TestMethod]
    public async Task InboxConsumeFilter_DeduplicatesCommitsRollsBackAndSignalsOutbox()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildTestProvider(connection, time, dispatcher, useBusOutbox: true);
        await EnsureCreatedAsync(provider);

        var signal = provider.GetRequiredService<OutboxDeliverySignal<OutboxTestDbContext>>();
        Guid messageId = Guid.CreateVersion7();
        int executionCount = 0;

        // 1. Failing consumer rolls back InboxState, domain mutation, and staged outbox row.
        await using (AsyncServiceScope failScope = provider.CreateAsyncScope())
        {
            var filter = failScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var db = failScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var sinkScope = failScope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            var context = new StubConsumeContext(messageId, "orders-ep");

            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await filter.InvokeAsync(context, async (_, ct) =>
                {
                    db.Orders.Add(new TestOrderEntity { OrderNumber = "ROLLBACK" });
                    await db.SaveChangesAsync(ct);
                    await sinkScope.CurrentSink!.CaptureAsync(CreatePreparedEnvelope(BrokerOutgoingOperationKind.Publish), ct);
                    throw new InvalidOperationException("boom");
                }));
        }

        await using (AsyncServiceScope verifyRollbackScope = provider.CreateAsyncScope())
        {
            var db = verifyRollbackScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(0, await db.Set<InboxState>().CountAsync());
            Assert.AreEqual(0, await db.Orders.CountAsync());
            Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync());
        }

        // 2. Retry succeeds, commits atomically, and signals OutboxDeliverySignal.
        await using (AsyncServiceScope successScope = provider.CreateAsyncScope())
        {
            var filter = successScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var db = successScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var sinkScope = successScope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            var context = new StubConsumeContext(messageId, "orders-ep");

            await filter.InvokeAsync(context, async (_, ct) =>
            {
                executionCount++;
                db.Orders.Add(new TestOrderEntity { OrderNumber = "COMMITTED" });
                await sinkScope.CurrentSink!.CaptureAsync(CreatePreparedEnvelope(BrokerOutgoingOperationKind.Publish), ct);
            });
        }

        await signal.WaitAsync(TimeSpan.FromMinutes(1), time);

        // 3. Duplicate redelivery skips consumer completely.
        await using (AsyncServiceScope duplicateScope = provider.CreateAsyncScope())
        {
            var filter = duplicateScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var context = new StubConsumeContext(messageId, "orders-ep");

            await filter.InvokeAsync(context, (_, _) =>
            {
                executionCount++;
                return Task.CompletedTask;
            });
        }

        Assert.AreEqual(1, executionCount);

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Orders.CountAsync());
        InboxState inbox = await verifyDb.Set<InboxState>().SingleAsync();
        Assert.IsNotNull(inbox.ProcessedAtUtc);
        OutboxMessage outbox = await verifyDb.Set<OutboxMessage>().SingleAsync();
        Assert.AreEqual(messageId, outbox.InboxMessageId);
        Assert.AreEqual("orders-ep", outbox.InboxEndpointName);
    }

    [TestMethod]
    public async Task InboxCleanupService_PurgesExpiredRowsInBoundedBatches()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var startUtc = new DateTimeOffset(2026, 5, 1, 12, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildTestProvider(
            connection,
            time,
            dispatcher,
            useBusOutbox: false,
            configureOutbox: o =>
            {
                o.DuplicateDetectionWindow = TimeSpan.FromDays(3);
                o.OutboxRetentionWindow = TimeSpan.FromDays(7);
                o.CleanupBatchSize = 2;
            });
        await EnsureCreatedAsync(provider);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            for (int i = 0; i < 3; i++)
            {
                db.Set<InboxState>().Add(new InboxState
                {
                    MessageId = Guid.CreateVersion7(),
                    EndpointName = "ep",
                    ReceivedAtUtc = startUtc.AddDays(-5).UtcDateTime,
                    ProcessedAtUtc = startUtc.AddDays(-4).UtcDateTime,
                    ConcurrencyToken = Guid.CreateVersion7(),
                });

                db.Set<OutboxMessage>().Add(new OutboxMessage
                {
                    MessageId = Guid.CreateVersion7(),
                    OperationKind = OutboxOperationKind.Publish,
                    EndpointName = string.Empty,
                    PrimaryMessageType = "urn:test:event",
                    MessageTypesJson = "[\"urn:test:event\"]",
                    EnvelopeJsonUtf8 = [1, 2, 3],
                    CreatedAtUtc = startUtc.AddDays(-9).UtcDateTime,
                    DeliveredAtUtc = startUtc.AddDays(-8).UtcDateTime,
                });
            }

            // Recent inbox row & recent delivered outbox row & pending outbox row must be preserved.
            db.Set<InboxState>().Add(new InboxState
            {
                MessageId = Guid.CreateVersion7(),
                EndpointName = "ep",
                ReceivedAtUtc = startUtc.AddDays(-1).UtcDateTime,
                ProcessedAtUtc = startUtc.AddDays(-1).UtcDateTime,
                ConcurrencyToken = Guid.CreateVersion7(),
            });
            db.Set<OutboxMessage>().Add(new OutboxMessage
            {
                MessageId = Guid.CreateVersion7(),
                OperationKind = OutboxOperationKind.Publish,
                EndpointName = string.Empty,
                PrimaryMessageType = "urn:test:event",
                MessageTypesJson = "[\"urn:test:event\"]",
                EnvelopeJsonUtf8 = [1, 2, 3],
                CreatedAtUtc = startUtc.AddDays(-2).UtcDateTime,
                DeliveredAtUtc = startUtc.AddDays(-1).UtcDateTime,
            });
            db.Set<OutboxMessage>().Add(new OutboxMessage
            {
                MessageId = Guid.CreateVersion7(),
                OperationKind = OutboxOperationKind.Publish,
                EndpointName = string.Empty,
                PrimaryMessageType = "urn:test:event",
                MessageTypesJson = "[\"urn:test:event\"]",
                EnvelopeJsonUtf8 = [1, 2, 3],
                CreatedAtUtc = startUtc.AddDays(-30).UtcDateTime,
                DeliveredAtUtc = null,
            });

            await db.SaveChangesAsync();
        }

        var cleanupService = provider.GetRequiredService<InboxCleanupService<OutboxTestDbContext>>();
        (int inboxPurged, int outboxPurged) = await cleanupService.PurgeOnceAsync();

        Assert.AreEqual(3, inboxPurged);
        Assert.AreEqual(3, outboxPurged);

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Set<InboxState>().CountAsync());
        Assert.AreEqual(2, await verifyDb.Set<OutboxMessage>().CountAsync());
    }

    [TestMethod]
    public async Task HostedServices_StartAndStop_AreIdempotent()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildTestProvider(connection, time, dispatcher, useBusOutbox: false);
        await EnsureCreatedAsync(provider);

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        var cleanup = provider.GetRequiredService<InboxCleanupService<OutboxTestDbContext>>();

        await delivery.StartAsync();
        await delivery.StartAsync();
        await cleanup.StartAsync();
        await cleanup.StartAsync();

        await delivery.StopAsync();
        await delivery.StopAsync();
        await cleanup.StopAsync();
        await cleanup.StopAsync();
    }

    [TestMethod]
    public async Task UseEntityFrameworkInbox_EndpointAndGlobalExtensions_RegisterFilter()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>();
            cfg.UseEntityFrameworkInbox<OutboxTestDbContext>();
            cfg.ReceiveEndpoint("test-inbox-ep", ep => ep.UseEntityFrameworkInbox<OutboxTestDbContext>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        Assert.IsNotNull(scope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>());
    }

    private static SqliteConnection CreateOpenSqliteConnection()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    private static ServiceProvider BuildTestProvider(
        SqliteConnection connection,
        TimeProvider timeProvider,
        IRawBrokerTransportDispatcher dispatcher,
        bool useBusOutbox,
        Action<IEntityFrameworkOutboxConfigurator>? configureOutbox = null)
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
                if (useBusOutbox)
                {
                    o.UseBusOutbox();
                }

                configureOutbox?.Invoke(o);
            });
        });

        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    private static async Task EnsureCreatedAsync(ServiceProvider provider)
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        await db.Database.EnsureCreatedAsync();
    }

    private static OutboxMessageRecord CreateRecord(long sequenceNumber, OutboxOperationKind kind, int payloadLength) =>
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
            CreatedAtUtc: DateTimeOffset.UtcNow);

    private static PreparedOutgoingEnvelope CreatePreparedEnvelope(BrokerOutgoingOperationKind kind) =>
        new(
            MessageId: Guid.CreateVersion7(),
            OperationKind: kind,
            EndpointName: kind == BrokerOutgoingOperationKind.Send ? "orders-queue" : string.Empty,
            PartitionKey: null,
            PrimaryMessageType: "urn:message:test:event",
            MessageTypes: ["urn:message:test:event"],
            EnvelopeJsonUtf8: new byte[] { 1, 2, 3, 4 },
            CreatedAtUtc: DateTimeOffset.UtcNow);
}
