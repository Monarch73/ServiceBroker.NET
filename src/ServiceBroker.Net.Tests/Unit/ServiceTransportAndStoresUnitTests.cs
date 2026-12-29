using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Reflection;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Pure in-memory unit tests verifying Wave 2 persistence stores, <see cref="TopologyScriptGenerator"/>
/// dynamic reply DDL, <see cref="BrokerEngine"/>/<c>Broker/</c> decoupling, and cleanliness invariants
/// with zero SQL Server dependency.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceTransportAndStoresUnitTests
{
    private static readonly string[] ProhibitedBrokerSqlIdentifiers =
    [
        "SqlCommand",
        "SqlConnection",
        "SqlTransaction",
        "TransactionScope",
        "CREATE QUEUE",
        "DROP QUEUE",
        "SqlDialogPoolStore",
        "SqlSubscriptionStore",
        "SqlDelayedRetryStore",
        "SqlDynamicReplyTopologyStore",
        "SqlBrokerTransactionContext",
        "SqlBrokerTransactionFactory",
        "SqlBrokerConnectionSession",
    ];

    private static readonly string[] ProhibitedBrokerGrpcIdentifiers =
    [
        "Grpc.Core",
        "Google.Protobuf",
        "ServiceBroker.Net.Protocol.V1",
        "RpcException",
        "IAsyncStreamReader",
        "IServerStreamWriter",
        "ServerCallContext",
    ];

    private static readonly string[] ProhibitedSqlClientIdentifiers =
    [
        "Microsoft.Data.SqlClient",
        "SqlException",
        "SqlConnection",
        "SqlTransaction",
        "SqlCommand",
        "SqlDataReader",
        "SqlParameter",
        "SqlBrokerTransactionContext",
        "SqlBrokerTransactionFactory",
        "SqlBrokerConnectionSession",
        "SqlDeadLetterQueueStore",
        "SqlDialogMaintenanceStore",
        "SqlBrokerCatalogStore",
        "SqlBrokerCatalogReader",
    ];

    private static readonly string[] ExpectedBillingSubscriber = ["//servicebroker.net/services/billing"];
    private static readonly string[] ExpectedAuditAndBillingSubscribers = ["//servicebroker.net/services/audit", "//servicebroker.net/services/billing"];
    private static readonly string[] ExpectedAuditSubscriber = ["//servicebroker.net/services/audit"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task DialogPoolManager_SlotCreationRotationAndCommitAtomicity_UsesSingleAutonomousTransaction()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 13, 19, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        var store = new InMemoryDialogPoolStore();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            MaxDialogAge = TimeSpan.FromMinutes(10),
            MaxMessagesPerDialog = 5,
            DialogPoolSize = 4,
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());

        using var pool = new DialogPoolManager(store, txFactory, transport, options, timeProvider: timeProvider);

        // 1. First acquire creates a new dialog inside a single autonomous transaction.
        CachedDialogSlot created = await pool.AcquireSlotAsync(
            model,
            model.Endpoints.Count > 0 ? model.Endpoints[0].ServiceUri : "//servicebroker.net/services/orders",
            slotIndex: 0,
            cancellationToken: TestContext.CancellationToken);

        Assert.AreNotEqual(Guid.Empty, created.ConversationHandle);
        Assert.AreEqual(1, txFactory.AutonomousExecutions);
        Assert.AreEqual(1, txFactory.CommittedCount);
        Assert.AreEqual(0, txFactory.RolledBackCount);
        Assert.AreEqual(1, store.TryReadCount);
        Assert.AreEqual(1, store.UpsertCount);
        Assert.AreEqual(1, transport.BeginDialogCalls.Count);
        Assert.AreEqual(0, transport.EndConversationCalls.Count);

        // 2. Subsequent acquire before expiry reuses cached slot without touching DB/transaction factory.
        CachedDialogSlot reused = await pool.AcquireSlotAsync(
            model,
            "//servicebroker.net/services/orders",
            slotIndex: 0,
            cancellationToken: TestContext.CancellationToken);
        Assert.AreEqual(created.ConversationHandle, reused.ConversationHandle);
        Assert.AreEqual(1, txFactory.AutonomousExecutions);

        // 3. Advance past MaxDialogAge -> rotates in one atomic autonomous tx (TryRead -> BeginDialog -> Upsert -> EndConversation -> Commit).
        timeProvider.Advance(TimeSpan.FromMinutes(11));
        CachedDialogSlot rotated = await pool.AcquireSlotAsync(
            model,
            "//servicebroker.net/services/orders",
            slotIndex: 0,
            cancellationToken: TestContext.CancellationToken);

        Assert.AreNotEqual(created.ConversationHandle, rotated.ConversationHandle);
        Assert.AreEqual(1L, pool.RotationCount);
        Assert.AreEqual(2, txFactory.AutonomousExecutions);
        Assert.AreEqual(2, txFactory.CommittedCount);
        Assert.AreEqual(2, store.TryReadCount);
        Assert.AreEqual(2, store.UpsertCount);
        Assert.AreEqual(1, transport.EndConversationCalls.Count);
        Assert.AreEqual(created.ConversationHandle, transport.EndConversationCalls[0]);

        // 4. Commit failure during rotation rolls back and preserves previously committed slot in memory & store.
        timeProvider.Advance(TimeSpan.FromMinutes(11));
        txFactory.ThrowOnNextCommit = new InvalidOperationException("Simulated commit failure");

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            pool.AcquireSlotAsync(
                model,
                "//servicebroker.net/services/orders",
                slotIndex: 0,
                cancellationToken: TestContext.CancellationToken));

        Assert.AreEqual(1, txFactory.RolledBackCount);
        Assert.AreEqual(1L, pool.RotationCount);

        // Advancing time back inside rotated slot's lifetime confirms cache was not poisoned by failed commit.
        timeProvider.SetUtcNow(rotated.ExpiresAtUtc.AddMinutes(-1));
        CachedDialogSlot stillValid = await pool.AcquireSlotAsync(
            model,
            "//servicebroker.net/services/orders",
            slotIndex: 0,
            cancellationToken: TestContext.CancellationToken);
        Assert.AreEqual(rotated.ConversationHandle, stillValid.ConversationHandle);
    }

    [TestMethod]
    public async Task DialogPoolManager_SendWithRecoveryAsync_PinsSlotPerTransactionAcrossMaxMessagesPerDialog()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 13, 19, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        var store = new InMemoryDialogPoolStore();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            MaxDialogAge = TimeSpan.FromMinutes(10),
            MaxMessagesPerDialog = 2,
            DialogPoolSize = 4,
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());

        using var pool = new DialogPoolManager(store, txFactory, transport, options, timeProvider: timeProvider);
        const string targetUri = "//servicebroker.net/services/orders";

        await using (var batchTx = new FakeBrokerTransactionContext(txFactory))
        {
            for (int i = 0; i < 5; i++)
            {
                await pool.SendWithRecoveryAsync(
                    model,
                    batchTx,
                    targetUri,
                    slotIndex: 0,
                    model.EnvelopeMessageTypeUri,
                    new byte[] { (byte)i },
                    cancellationToken: TestContext.CancellationToken);
            }
        }

        Assert.AreEqual(0L, pool.RotationCount, "A single transaction must not rotate its own active dialog slot mid-batch.");
        Assert.AreEqual(0, transport.EndConversationCalls.Count);
        Assert.AreEqual(1, transport.BeginDialogCalls.Count);

        // Next transaction rotates cleanly outside the finished batch transaction.
        await using (var nextTx = new FakeBrokerTransactionContext(txFactory))
        {
            await pool.SendWithRecoveryAsync(
                model,
                nextTx,
                targetUri,
                slotIndex: 0,
                model.EnvelopeMessageTypeUri,
                new byte[] { 99 },
                cancellationToken: TestContext.CancellationToken);
        }

        Assert.AreEqual(1L, pool.RotationCount);
        Assert.AreEqual(1, transport.EndConversationCalls.Count);
        Assert.AreEqual(2, transport.BeginDialogCalls.Count);
    }

    [TestMethod]
    public async Task DialogPoolManager_NewBrokerGuidChange_PurgesAllSlotsAndRebuilds()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 13, 19, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        Guid initialBrokerGuid = Guid.NewGuid();
        var store = new InMemoryDialogPoolStore { ServiceBrokerGuid = initialBrokerGuid };
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());

        using var pool = new DialogPoolManager(store, txFactory, transport, options, timeProvider: timeProvider);
        await pool.CaptureServiceBrokerGuidAsync(TestContext.CancellationToken);

        CachedDialogSlot slot0 = await pool.AcquireSlotAsync(
            model,
            "//servicebroker.net/services/orders",
            slotIndex: 0,
            cancellationToken: TestContext.CancellationToken);
        CachedDialogSlot slot1 = await pool.AcquireSlotAsync(
            model,
            "//servicebroker.net/services/billing",
            slotIndex: 1,
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(2, store.SlotCount);

        // Simulate database restore with SET NEW_BROKER
        store.ServiceBrokerGuid = Guid.NewGuid();
        CachedDialogSlot rebuilt = await pool.RecoverBrokenSlotAsync(
            model,
            "//servicebroker.net/services/orders",
            slotIndex: 0,
            slot0.ConversationHandle,
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(1L, pool.NewBrokerRecoveryCount);
        Assert.AreEqual(1, store.DeleteByInitiatorCount);
        Assert.AreEqual(0, store.DeleteSlotIfHandleMatchesCount);
        Assert.AreNotEqual(slot0.ConversationHandle, rebuilt.ConversationHandle);
        Assert.AreEqual(1, store.SlotCount);

        // Verify slot1 was also purged from in-memory cache so next acquire creates a fresh handle
        CachedDialogSlot rebuiltSlot1 = await pool.AcquireSlotAsync(
            model,
            "//servicebroker.net/services/billing",
            slotIndex: 1,
            cancellationToken: TestContext.CancellationToken);
        Assert.AreNotEqual(slot1.ConversationHandle, rebuiltSlot1.ConversationHandle);
    }

    [TestMethod]
    public async Task SubscriptionRegistry_TtlCacheHitRefreshAndMutationInvalidations_UseStoreCleanly()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 13, 19, 0, 0, TimeSpan.Zero));
        var store = new InMemorySubscriptionStore();
        store.Seed("urn:message:orders:placed:v1", "//servicebroker.net/services/billing", "billing");

        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SubscriptionCacheTtl = TimeSpan.FromSeconds(30),
        });

        using var registry = new SubscriptionRegistry(store, options, timeProvider);

        // 1. Initial resolve loads from store.
        IReadOnlyList<string> first = await registry.ResolveSubscriberServicesAsync(
            "sb",
            ["urn:message:orders:placed:v1"],
            static () => throw new AssertFailedException("Unfiltered bindings must not read the envelope."),
            TestContext.CancellationToken);
        CollectionAssert.AreEqual(ExpectedBillingSubscriber, first.ToArray());
        Assert.AreEqual(1, store.LoadIndexCount);

        // 2. Subsequent resolve within TTL hits cache without querying store.
        timeProvider.Advance(TimeSpan.FromSeconds(15));
        IReadOnlyList<string> cached = await registry.ResolveSubscriberServicesAsync(
            "sb",
            ["urn:message:orders:placed:v1"],
            static () => throw new AssertFailedException("Unfiltered bindings must not read the envelope."),
            TestContext.CancellationToken);
        CollectionAssert.AreEqual(ExpectedBillingSubscriber, cached.ToArray());
        Assert.AreEqual(1, store.LoadIndexCount);

        // 3. Advancing past TTL refreshes from store.
        timeProvider.Advance(TimeSpan.FromSeconds(20));
        _ = await registry.ResolveSubscriberServicesAsync(
            "sb",
            ["urn:message:orders:placed:v1"],
            static () => throw new AssertFailedException("Unfiltered bindings must not read the envelope."),
            TestContext.CancellationToken);
        Assert.AreEqual(2, store.LoadIndexCount);

        // 4. Upsert invalidates cache immediately even before TTL expires.
        await registry.UpsertSubscriptionBindingsAsync(
            "sb",
            "//servicebroker.net/services/audit",
            "audit",
            [SubscriptionBinding.CreateUnfiltered("urn:message:orders:placed:v1")],
            TestContext.CancellationToken);

        IReadOnlyList<string> afterUpsert = await registry.ResolveSubscriberServicesAsync(
            "sb",
            ["urn:message:orders:placed:v1"],
            static () => throw new AssertFailedException("Unfiltered bindings must not read the envelope."),
            TestContext.CancellationToken);
        CollectionAssert.AreEquivalent(
            ExpectedAuditAndBillingSubscribers,
            afterUpsert.ToArray());
        Assert.AreEqual(3, store.LoadIndexCount);

        // 5. Delete invalidates cache immediately when a row is deleted.
        bool deleted = await registry.DeleteSubscriptionAsync(
            "sb",
            "urn:message:orders:placed:v1",
            "//servicebroker.net/services/billing",
            cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(deleted);

        IReadOnlyList<string> afterDelete = await registry.ResolveSubscriberServicesAsync(
            "sb",
            ["urn:message:orders:placed:v1"],
            static () => throw new AssertFailedException("Unfiltered bindings must not read the envelope."),
            TestContext.CancellationToken);
        CollectionAssert.AreEqual(ExpectedAuditSubscriber, afterDelete.ToArray());
        Assert.AreEqual(4, store.LoadIndexCount);
    }

    [TestMethod]
    public async Task DelayedRetrySchedulerAndWorker_EndToEndFlow_CallsExpectedTransportAndStoreSequence()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 13, 19, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var callLog = new List<string>();
        var transport = new RecordingServiceBrokerTransport(callLog);
        var delayedStore = new InMemoryDelayedRetryStore(callLog);
        var dialogPoolStore = new InMemoryDialogPoolStore();
        var subscriptionStore = new InMemorySubscriptionStore();
        var serializer = new SystemTextJsonMessageSerializer();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });

        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        using var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, options, timeProvider: timeProvider);
        var topologyProvider = new FakeTopologyStateProvider(model);
        var dispatcher = new FakeBrokerMessageDispatcher(dialogPool, model);

        EndpointTopologyModel endpoint = model.Endpoints[0];
        var scheduler = new DelayedRetryScheduler(delayedStore, transport, serializer, timeProvider: timeProvider);
        var originalEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:order:v1",
            MessageTypes = ["urn:message:ut:order:v1"],
            SchemaVersion = 1,
            SentAt = timeProvider.GetUtcNow(),
            SourceService = model.BusInitiatorServiceUri,
            DestinationService = endpoint.ServiceUri,
            Payload = serializer.SerializePayload(new TestOrder(42), typeof(TestOrder)),
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.PartitionKey] = "cust-42",
            },
        };

        await using IBrokerTransactionContext receiveTx = await txFactory.BeginTransactionAsync(TestContext.CancellationToken);
        Guid timerHandle = await scheduler.ScheduleAsync(
            model,
            endpoint,
            receiveTx,
            originalEnvelope,
            delaySeconds: 15,
            immediateRetryAttempts: 2,
            TestContext.CancellationToken);
        await receiveTx.CommitAsync(TestContext.CancellationToken);

        Assert.AreEqual(1L, scheduler.ScheduledCount);
        CollectionAssert.AreEqual(
            new[]
            {
                $"BeginDialog:{model.RetryServiceUri}->{model.RetryServiceUri}",
                $"Insert:{timerHandle}",
                $"BeginTimer:{timerHandle}:15",
            },
            callLog);

        // Now drive DelayedRetryWorker with a DialogTimer wakeup for that handle.
        using var workerCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        transport.EnqueueReceiveBatch(
        [
            new ReceivedBrokerMessage(
                ConversationGroupId: Guid.NewGuid(),
                ConversationHandle: timerHandle,
                MessageSequenceNumber: 1,
                MessageTypeName: ServiceBrokerSystemMessageTypes.DialogTimer,
                MessageBody: ReadOnlyMemory<byte>.Empty,
                ServiceName: model.RetryServiceUri,
                ContractName: model.RetryContractUri,
                QueuingOrder: 1),
        ]);

        // Cancel worker cleanly once the redelivery completes and transport ends the timer conversation.
        transport.OnEndConversation = handle =>
        {
            if (handle == timerHandle)
            {
                workerCts.Cancel();
            }
        };

        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        using var worker = new DelayedRetryWorker(
            topologyProvider,
            dispatcher,
            delayedStore,
            txFactory,
            transport,
            options,
            systemHandler,
            NullLogger<DelayedRetryWorker>.Instance,
            timeProvider);

        await worker.StartAsync(workerCts.Token);
        try
        {
            await (worker.ExecuteTask ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        }
        catch (OperationCanceledException)
        {
            // Expected cancellation once timer batch finishes.
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        Assert.AreEqual(1L, worker.RedeliveredCount);
        Assert.AreEqual(1, delayedStore.DeletedHandles.Count);
        Assert.AreEqual(timerHandle, delayedStore.DeletedHandles[0]);
        Assert.IsGreaterThanOrEqualTo(1, transport.SentMessages.Count);
        Assert.IsTrue(transport.EndConversationCalls.Contains(timerHandle));
    }

    [TestMethod]
    public async Task DelayedRetryWorker_TransientDispatchFailure_RollsBackSavepointRearmsTimerAndRedeliversOnce()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 28, 1, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        var delayedStore = new InMemoryDelayedRetryStore();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            ProvisioningMode = ProvisioningMode.AutoCreate,
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(500),
            SqlReconnectMaxDelay = TimeSpan.FromSeconds(30),
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var topologyProvider = new FakeTopologyStateProvider(model);

        Guid timerHandle = Guid.NewGuid();
        var entry = new DelayedRetryEntry(model.Endpoints[0].ServiceUri, "pk-retry", "{}"u8.ToArray());
        await delayedStore.InsertAsync(
            new FakeBrokerTransactionContext(txFactory),
            model.SchemaName,
            timerHandle,
            entry.TargetService,
            entry.PartitionKey,
            entry.EnvelopeBody,
            timeProvider.GetUtcNow().UtcDateTime,
            timeProvider.GetUtcNow().AddSeconds(1).UtcDateTime,
            attemptNumber: 1,
            TestContext.CancellationToken);

        txFactory.OnRollbackToSavepoint = _ => delayedStore.Restore(timerHandle, entry);

        var dispatcher = new FlakyMessageDispatcher(failCount: 6);
        using var workerCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        for (int i = 0; i < 7; i++)
        {
            transport.EnqueueReceiveBatch(
            [
                new ReceivedBrokerMessage(
                    ConversationGroupId: Guid.NewGuid(),
                    ConversationHandle: timerHandle,
                    MessageSequenceNumber: i + 1,
                    MessageTypeName: ServiceBrokerSystemMessageTypes.DialogTimer,
                    MessageBody: ReadOnlyMemory<byte>.Empty,
                    ServiceName: model.RetryServiceUri,
                    ContractName: model.RetryContractUri,
                    QueuingOrder: i + 1),
            ]);
        }

        transport.OnEndConversation = handle =>
        {
            if (handle == timerHandle)
            {
                workerCts.Cancel();
            }
        };

        using var worker = new DelayedRetryWorker(
            topologyProvider,
            dispatcher,
            delayedStore,
            txFactory,
            transport,
            options,
            new ServiceBrokerSystemMessageHandler(transport),
            NullLogger<DelayedRetryWorker>.Instance,
            timeProvider);

        await worker.StartAsync(workerCts.Token);
        try
        {
            await (worker.ExecuteTask ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        Assert.AreEqual(7, dispatcher.SendAttempts);
        Assert.AreEqual(1, dispatcher.DeliveredCount);
        Assert.AreEqual(1L, worker.RedeliveredCount);
        Assert.IsTrue(txFactory.EnsureXactAbortOffRequested);
        Assert.HasCount(6, txFactory.RolledBackSavepoints);
        Assert.AreEqual(0, txFactory.RolledBackCount);
        Assert.HasCount(6, transport.BeginTimerCalls);
        Assert.AreEqual(1, transport.BeginTimerCalls[0].TimeoutSeconds);
        Assert.AreEqual(2, transport.BeginTimerCalls[1].TimeoutSeconds);
        Assert.IsGreaterThanOrEqualTo(3, transport.BeginTimerCalls[2].TimeoutSeconds);
        CollectionAssert.AreEqual(new[] { timerHandle }, transport.EndConversationCalls);
    }

    [TestMethod]
    public async Task DialogPoolManager_CallerTransactionFallback_CachesSlotOnlyAfterCommitAndDiscardsOnSavepointOrOuterRollback()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 28, 10, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        var store = new InMemoryDialogPoolStore();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            ProvisioningMode = ProvisioningMode.AutoCreate,
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        using var pool = new DialogPoolManager(store, txFactory, transport, options, timeProvider: timeProvider);
        string targetUri = model.Endpoints[0].ServiceUri;

        // 1. Autonomous 2nd connection refused -> creates slot on caller tx, does NOT cache before commit, caches AFTER commit.
        txFactory.ThrowOnAutonomous = new InvalidOperationException("Pool exhausted.");
        await using (var tx1 = new HookedTransactionContext())
        {
            CachedDialogSlot fallbackSlot = await pool.AcquireSlotForTransactionAsync(model, tx1, targetUri, slotIndex: 0, cancellationToken: TestContext.CancellationToken);
            Assert.HasCount(1, transport.BeginDialogCalls);

            // Before commit, cache must still be empty so a concurrent/subsequent AcquireSlotAsync cannot see uncommitted dialog.
            txFactory.ThrowOnAutonomous = new InvalidOperationException("Still exhausted.");
            await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
                pool.AcquireSlotAsync(model, targetUri, slotIndex: 0, cancellationToken: TestContext.CancellationToken));

            await tx1.CommitAsync(TestContext.CancellationToken);

            // After commit, cache holds fallbackSlot and hits without touching ExecuteAutonomousAsync.
            CachedDialogSlot cached = await pool.AcquireSlotAsync(model, targetUri, slotIndex: 0, cancellationToken: TestContext.CancellationToken);
            Assert.AreEqual(fallbackSlot.ConversationHandle, cached.ConversationHandle);
        }

        // 2. Outer rollback / dispose without commit MUST NOT cache the fallback slot.
        txFactory.ThrowOnAutonomous = new InvalidOperationException("Pool exhausted.");
        await using (var tx2 = new HookedTransactionContext())
        {
            CachedDialogSlot uncommitted = await pool.AcquireSlotForTransactionAsync(model, tx2, targetUri, slotIndex: 1, cancellationToken: TestContext.CancellationToken);
            Assert.AreNotEqual(Guid.Empty, uncommitted.ConversationHandle);
            await tx2.RollbackAsync(TestContext.CancellationToken);
        }

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            pool.AcquireSlotAsync(model, targetUri, slotIndex: 1, cancellationToken: TestContext.CancellationToken));

        // 3. Savepoint rollback MUST evict the slot from transaction pinned state AND NOT cache it on outer commit.
        txFactory.ThrowOnAutonomous = new InvalidOperationException("Pool exhausted.");
        await using (var tx3 = new HookedTransactionContext())
        {
            await tx3.SavepointAsync("sb_msg_0", TestContext.CancellationToken);
            CachedDialogSlot rolledBackSlot = await pool.AcquireSlotForTransactionAsync(model, tx3, targetUri, slotIndex: 2, cancellationToken: TestContext.CancellationToken);
            Assert.IsTrue(await tx3.TryRollbackToSavepointAsync("sb_msg_0", TestContext.CancellationToken));
            await tx3.CommitAsync(TestContext.CancellationToken);

            Assert.AreNotEqual(Guid.Empty, rolledBackSlot.ConversationHandle);
        }

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            pool.AcquireSlotAsync(model, targetUri, slotIndex: 2, cancellationToken: TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task DialogPoolManager_FreshCachedSlotAvailableOnSecondConnectionFailure_ReusesWithoutRetiringOrFallback()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 28, 10, 30, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        var store = new InMemoryDialogPoolStore();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            ProvisioningMode = ProvisioningMode.AutoCreate,
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        using var pool = new DialogPoolManager(store, txFactory, transport, options, timeProvider: timeProvider);
        string targetUri = model.Endpoints[0].ServiceUri;

        // First call populates the slot normally via autonomous connection.
        CachedDialogSlot fresh = await pool.AcquireSlotAsync(model, targetUri, slotIndex: 0, cancellationToken: TestContext.CancellationToken);
        int beginCallsBefore = transport.BeginDialogCalls.Count;

        // Simulate a concurrent worker racing into AcquireSlotForTransactionAsync while autonomous pool is exhausted
        // AND the cached slot is already populated & fresh. Use reflection on private _slots only to verify expired-to-fresh race:
        // Replace slot with an expired entry, then swap a fresh entry inside ThrowOnAutonomous hook to simulate mid-wait refresh.
        var freshHandle = Guid.NewGuid();
        var slotsField = typeof(DialogPoolManager).GetField("_slots", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        var slotsDict = slotsField.GetValue(pool)!;
        Type keyType = slotsDict.GetType().GetGenericArguments()[0];
        object keyObj = Activator.CreateInstance(keyType, model.BusInitiatorServiceUri, targetUri, 0)!;
        var expiredSlot = new CachedDialogSlot(fresh.ConversationHandle, timeProvider.GetUtcNow().AddHours(-2), timeProvider.GetUtcNow().AddHours(-1), 0);
        var refreshedSlot = new CachedDialogSlot(freshHandle, timeProvider.GetUtcNow(), timeProvider.GetUtcNow().AddHours(1), 0);
        slotsDict.GetType().GetProperty("Item")!.SetValue(slotsDict, expiredSlot, [keyObj]);

        txFactory.OnAutonomousAttempt = () =>
        {
            // Simulate sibling worker refreshing _slots while this worker waited for a second connection.
            slotsDict.GetType().GetProperty("Item")!.SetValue(slotsDict, refreshedSlot, [keyObj]);
            throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
        };

        await using var tx = new HookedTransactionContext();
        CachedDialogSlot acquired = await pool.AcquireSlotForTransactionAsync(
            model,
            tx,
            targetUri,
            slotIndex: 0,
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(freshHandle, acquired.ConversationHandle, "Must reuse the fresh cached slot refreshed during autonomous wait.");
        Assert.HasCount(beginCallsBefore, transport.BeginDialogCalls, "Must NOT begin a replacement dialog.");
        Assert.IsEmpty(transport.EndConversationCalls, "Must NOT end the fresh cached dialog.");
    }

    [TestMethod]
    public async Task DialogPoolManager_ColdSlotInsertRace_ClosesUnusedDialogAndAdoptsWinner()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 28, 11, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        var store = new InMemoryDialogPoolStore();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            ProvisioningMode = ProvisioningMode.AutoCreate,
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        string targetUri = model.Endpoints[0].ServiceUri;
        Guid winnerHandle = Guid.NewGuid();
        DateTimeOffset now = timeProvider.GetUtcNow();

        store.OnBeforeTryInsert = key =>
        {
            // Simulate a competing worker/replica winning the INSERT race before our TryInsertSlotAsync lands.
            store.UpsertSlotAsync(
                new FakeBrokerTransactionContext(txFactory),
                model.SchemaName,
                key.Initiator,
                key.Target,
                key.Slot,
                winnerHandle,
                now.UtcDateTime,
                now.Add(options.Value.MaxDialogAge).UtcDateTime,
                messageCount: 0).GetAwaiter().GetResult();
        };

        using var pool = new DialogPoolManager(store, txFactory, transport, options, timeProvider: timeProvider);
        CachedDialogSlot adopted = await pool.AcquireSlotAsync(model, targetUri, slotIndex: 0, cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(winnerHandle, adopted.ConversationHandle, "Losing racer must adopt the winner's conversation handle.");
        Assert.HasCount(1, transport.BeginDialogCalls);
        Assert.HasCount(1, transport.EndConversationCalls, "Losing racer must gracefully end its unused dialog.");
        Assert.AreNotEqual(winnerHandle, transport.EndConversationCalls[0]);
    }

    [TestMethod]
    public async Task ReplyEndpointManager_DynamicReplyLifecycle_DelegatesCreateAndDropToTopologyStore()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 13, 19, 0, 0, TimeSpan.Zero));
        var txFactory = new FakeBrokerTransactionFactory();
        var transport = new RecordingServiceBrokerTransport();
        var dynamicReplyStore = new FakeDynamicReplyTopologyStore();
        var dialogPoolStore = new InMemoryDialogPoolStore();
        var subscriptionStore = new InMemorySubscriptionStore();
        var serializer = new SystemTextJsonMessageSerializer();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            ProvisioningMode = ProvisioningMode.AutoCreate,
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });

        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var topologyProvider = new FakeTopologyStateProvider(model);
        using var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, options, timeProvider: timeProvider);
        using var subscriptions = new SubscriptionRegistry(subscriptionStore, options, timeProvider);

        var pendingRequests = new PendingRequestRegistry();
        var replyWorker = new ReplyReceiveWorker(
            txFactory,
            transport,
            options,
            serializer,
            new ServiceBrokerSystemMessageHandler(transport),
            pendingRequests,
            NullLogger<ReplyReceiveWorker>.Instance,
            timeProvider);
        using var replyManager = new ReplyEndpointManager(
            topologyProvider,
            dynamicReplyStore,
            options,
            replyWorker,
            pendingRequests,
            NullLogger<ReplyEndpointManager>.Instance);
        var replyCoordinator = new RequestReplyCoordinator(
            replyManager,
            topologyProvider,
            subscriptions,
            new EndpointRoutingResolver(options),
            txFactory,
            transport,
            options,
            serializer,
            pendingRequests,
            timeProvider);

        using var requestCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        transport.OnBeginDialog = () => requestCts.Cancel();

        var requestEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:ping:v1",
            MessageTypes = ["urn:message:ut:ping:v1"],
            SchemaVersion = 1,
            SentAt = timeProvider.GetUtcNow(),
            SourceService = model.BusInitiatorServiceUri,
            Payload = serializer.SerializePayload(new TestOrder(7), typeof(TestOrder)),
        };

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(() =>
            replyCoordinator.SendRequestAsync(
                "orders",
                serializer.SerializeEnvelope(requestEnvelope),
                TimeSpan.FromSeconds(5),
                requestCts.Token));

        Assert.AreEqual(1, dynamicReplyStore.CreatedEndpoints.Count);
        Assert.IsTrue(replyManager.IsDynamicReplyEndpoint);
        Assert.AreEqual(dynamicReplyStore.CreatedEndpoints[0].QueueName, replyManager.ReplyQueueName);
        Assert.AreEqual(dynamicReplyStore.CreatedEndpoints[0].ServiceUri, replyManager.ReplyServiceUri);
        Assert.AreEqual(model.MessagingContractUri, dynamicReplyStore.CreatedEndpoints[0].ContractUri);

        await replyManager.StopAsync(TestContext.CancellationToken);

        Assert.AreEqual(1, dynamicReplyStore.DroppedEndpoints.Count);
        Assert.AreEqual(dynamicReplyStore.CreatedEndpoints[0].SchemaName, dynamicReplyStore.DroppedEndpoints[0].SchemaName);
        Assert.AreEqual(dynamicReplyStore.CreatedEndpoints[0].QueueName, dynamicReplyStore.DroppedEndpoints[0].QueueName);
        Assert.AreEqual(dynamicReplyStore.CreatedEndpoints[0].ServiceUri, dynamicReplyStore.DroppedEndpoints[0].ServiceUri);
    }

    [TestMethod]
    public void TopologyScriptGenerator_DynamicReplyDdl_GeneratesValidAndEscapedStatements()
    {
        IReadOnlyList<string> createStatements = TopologyScriptGenerator.GenerateDynamicReplyCreateStatements(
            "sb",
            "q_reply_abc123",
            "//servicebroker.net/services/reply/abc'123]test",
            "//servicebroker.net/contracts/messaging/v1");

        Assert.AreEqual(2, createStatements.Count);
        Assert.AreEqual(
            "CREATE QUEUE [sb].[q_reply_abc123] WITH STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = ON);",
            createStatements[0]);
        Assert.AreEqual(
            "CREATE SERVICE [//servicebroker.net/services/reply/abc'123]]test] ON QUEUE [sb].[q_reply_abc123] ([//servicebroker.net/contracts/messaging/v1]);",
            createStatements[1]);

        string dropScript = TopologyScriptGenerator.GenerateDynamicReplyDropStatement(
            "sb",
            "q_reply_abc123",
            "//servicebroker.net/services/reply/abc'123]test");

        StringAssert.Contains(
            dropScript,
            "IF EXISTS (SELECT 1 FROM sys.services WHERE name = N'//servicebroker.net/services/reply/abc''123]test')",
            StringComparison.Ordinal);
        StringAssert.Contains(
            dropScript,
            "DROP SERVICE [//servicebroker.net/services/reply/abc'123]]test];",
            StringComparison.Ordinal);
        StringAssert.Contains(
            dropScript,
            "WHERE s.name = N'sb' AND q.name = N'q_reply_abc123'",
            StringComparison.Ordinal);
        StringAssert.Contains(
            dropScript,
            "DROP QUEUE [sb].[q_reply_abc123];",
            StringComparison.Ordinal);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            TopologyScriptGenerator.GenerateDynamicReplyCreateStatements(
                "sb];DROP TABLE x--",
                "q_reply_abc123",
                "//servicebroker.net/services/reply/abc",
                "//servicebroker.net/contracts/messaging/v1"));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            TopologyScriptGenerator.GenerateDynamicReplyDropStatement(
                "sb",
                "bad-queue-name!",
                "//servicebroker.net/services/reply/abc"));
    }

    [TestMethod]
    public void BrokerDirectory_ContainsZeroRawSqlDdlOrTransactionScopeReferences()
    {
        List<string> violations = FindProhibitedIdentifiersInBrokerDirectory(ProhibitedBrokerSqlIdentifiers);
        Assert.AreEqual(
            0,
            violations.Count,
            $"Prohibited SQL/DDL/TransactionScope references found in ServiceBroker.Net.Service/Broker/: {string.Join("; ", violations)}");
    }

    [TestMethod]
    public void BrokerDirectory_ContainsZeroGrpcOrProtobufReferences()
    {
        List<string> violations = FindProhibitedIdentifiersInBrokerDirectory(ProhibitedBrokerGrpcIdentifiers);
        Assert.AreEqual(
            0,
            violations.Count,
            $"Prohibited gRPC/Protobuf references found in ServiceBroker.Net.Service/Broker/: {string.Join("; ", violations)}");
    }

    [TestMethod]
    public void BrokerGrpcAndManagement_ContainZeroSqlClientReferences()
    {
        string repoRoot = FindRepositoryRoot();
        string[] subDirectories = ["Broker", "Grpc", "Management", "Health"];
        var violations = new List<string>();

        foreach (string subDir in subDirectories)
        {
            string fullDir = Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", subDir);
            Assert.IsTrue(Directory.Exists(fullDir), $"Expected directory at '{fullDir}'.");

            foreach (string filePath in Directory.EnumerateFiles(fullDir, "*.cs", SearchOption.AllDirectories))
            {
                string source = File.ReadAllText(filePath);
                foreach (string prohibited in ProhibitedSqlClientIdentifiers)
                {
                    if (Regex.IsMatch(source, $@"\b{Regex.Escape(prohibited)}\b", RegexOptions.CultureInvariant))
                    {
                        violations.Add($"{subDir}/{Path.GetFileName(filePath)} contains '{prohibited}'");
                    }
                }
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Prohibited SqlClient/store references found in Broker/, Grpc/, Management/, or Health/: {string.Join("; ", violations)}");
    }

    private static List<string> FindProhibitedIdentifiersInBrokerDirectory(string[] prohibitedIdentifiers)
    {
        string repoRoot = FindRepositoryRoot();
        string brokerDir = Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Broker");
        Assert.IsTrue(Directory.Exists(brokerDir), $"Expected Broker directory at '{brokerDir}'.");

        var violations = new List<string>();
        foreach (string filePath in Directory.EnumerateFiles(brokerDir, "*.cs", SearchOption.AllDirectories))
        {
            string source = File.ReadAllText(filePath);
            foreach (string prohibited in prohibitedIdentifiers)
            {
                if (Regex.IsMatch(source, $@"\b{Regex.Escape(prohibited)}\b", RegexOptions.CultureInvariant))
                {
                    violations.Add($"{Path.GetFileName(filePath)} contains '{prohibited}'");
                }
            }
        }

        return violations;
    }

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? dir = new(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "ServiceBroker.Net.slnx")))
            {
                return dir.FullName;
            }

            dir = dir.Parent;
        }

        throw new InvalidOperationException("Could not locate ServiceBroker.Net.slnx repository root.");
    }

    private sealed record TestOrder(int OrderId);

    private sealed class MutableTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        private DateTimeOffset _utcNow = utcNow;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public void Advance(TimeSpan delta) => _utcNow = _utcNow.Add(delta);

        public void SetUtcNow(DateTimeOffset value) => _utcNow = value;
    }

    private sealed class DummySqlConnectionFactory : ISqlConnectionFactory
    {
        public string DescribeTarget() => "localhost/sb_ut";

        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException("Unit test must not open real SQL connections.");
    }

    private sealed class FakeBrokerTransactionContext(FakeBrokerTransactionFactory factory) : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            if (factory.ThrowOnNextCommit is not null)
            {
                Exception ex = factory.ThrowOnNextCommit;
                factory.ThrowOnNextCommit = null;
                throw ex;
            }

            factory.CommittedCount++;
            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            factory.RolledBackCount++;
            return Task.CompletedTask;
        }

        public Task SafeRollbackAsync()
        {
            factory.RolledBackCount++;
            return Task.CompletedTask;
        }

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            factory.RolledBackSavepoints.Add(savepointName);
            factory.OnRollbackToSavepoint?.Invoke(savepointName);
            return Task.FromResult(true);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeBrokerConnectionSession(FakeBrokerTransactionFactory factory) : IBrokerConnectionSession
    {
        public bool IsOpen => true;

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(factory));

        public void ClearPoolOnTransientError(Exception exception)
        {
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeBrokerTransactionFactory : IBrokerTransactionFactory
    {
        public int AutonomousExecutions { get; private set; }

        public int CommittedCount { get; set; }

        public int RolledBackCount { get; set; }

        public bool EnsureXactAbortOffRequested { get; private set; }

        public List<string> RolledBackSavepoints { get; } = [];

        public Action<string>? OnRollbackToSavepoint { get; set; }

        public Exception? ThrowOnNextCommit { get; set; }

        public Exception? ThrowOnAutonomous { get; set; }

        public Action? OnAutonomousAttempt { get; set; }

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(
            bool ensureXactAbortOff = false,
            CancellationToken cancellationToken = default)
        {
            if (ensureXactAbortOff)
            {
                EnsureXactAbortOffRequested = true;
            }

            return ValueTask.FromResult<IBrokerConnectionSession>(new FakeBrokerConnectionSession(this));
        }

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(this));

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(this));

        public Task ExecuteAutonomousAsync(
            Func<IBrokerTransactionContext, CancellationToken, Task> action,
            CancellationToken cancellationToken = default) =>
            ExecuteAutonomousAsync(
                async (tx, ct) =>
                {
                    await action(tx, ct).ConfigureAwait(false);
                    return 0;
                },
                cancellationToken);

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(
            Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action,
            CancellationToken cancellationToken = default)
        {
            AutonomousExecutions++;
            OnAutonomousAttempt?.Invoke();

            if (ThrowOnAutonomous is not null)
            {
                throw ThrowOnAutonomous;
            }

            await using var context = new FakeBrokerTransactionContext(this);
            try
            {
                TResult result = await action(context, cancellationToken).ConfigureAwait(false);
                await context.CommitAsync(cancellationToken).ConfigureAwait(false);
                return result;
            }
            catch
            {
                await context.SafeRollbackAsync().ConfigureAwait(false);
                throw;
            }
        }
    }

    private sealed class RecordingServiceBrokerTransport(List<string>? callLog = null) : IServiceBrokerTransport
    {
        private readonly ConcurrentQueue<IReadOnlyList<ReceivedBrokerMessage>> _batches = new();

        public List<string> BeginDialogCalls { get; } = [];

        public List<Guid> EndConversationCalls { get; } = [];

        public List<(Guid Handle, string MessageType, ReadOnlyMemory<byte> Body)> SentMessages { get; } = [];

        public Action<Guid>? OnEndConversation { get; set; }

        public Action? OnBeginDialog { get; set; }

        public void EnqueueReceiveBatch(IReadOnlyList<ReceivedBrokerMessage> batch) => _batches.Enqueue(batch);

        public Task<Guid> BeginDialogAsync(
            IBrokerTransactionContext transaction,
            string fromServiceUri,
            string toServiceUri,
            string contractUri,
            bool enableEncryption = false,
            int? lifetimeSeconds = null,
            string? brokerInstanceSpecifier = null,
            Guid? relatedConversationGroupId = null,
            CancellationToken cancellationToken = default)
        {
            OnBeginDialog?.Invoke();
            cancellationToken.ThrowIfCancellationRequested();
            Guid handle = Guid.NewGuid();
            BeginDialogCalls.Add(toServiceUri);
            callLog?.Add($"BeginDialog:{fromServiceUri}->{toServiceUri}");
            return Task.FromResult(handle);
        }

        public Task SendAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            string messageTypeUri,
            ReadOnlyMemory<byte> body,
            CancellationToken cancellationToken = default)
        {
            SentMessages.Add((conversationHandle, messageTypeUri, body));
            return Task.CompletedTask;
        }

        public Task SendMulticastAsync(
            IBrokerTransactionContext transaction,
            IReadOnlyList<Guid> conversationHandles,
            string messageTypeUri,
            ReadOnlyMemory<byte> body,
            CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public async Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string queueName,
            int batchSize = SqlServiceBrokerTransport.MaxReceiveBatchSize,
            int waitTimeoutMs = 5_000,
            CancellationToken cancellationToken = default)
        {
            if (_batches.TryDequeue(out IReadOnlyList<ReceivedBrokerMessage>? batch))
            {
                return batch;
            }

            await Task.Delay(25, cancellationToken).ConfigureAwait(false);
            return [];
        }

        public Task EndConversationAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int? errorCode = null,
            string? errorDescription = null,
            CancellationToken cancellationToken = default)
        {
            EndConversationCalls.Add(conversationHandle);
            OnEndConversation?.Invoke(conversationHandle);
            return Task.CompletedTask;
        }

        public List<(Guid Handle, int TimeoutSeconds)> BeginTimerCalls { get; } = [];

        public Task BeginConversationTimerAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int timeoutSeconds,
            CancellationToken cancellationToken = default)
        {
            BeginTimerCalls.Add((conversationHandle, timeoutSeconds));
            callLog?.Add(string.Create(CultureInfo.InvariantCulture, $"BeginTimer:{conversationHandle}:{timeoutSeconds}"));
            return Task.CompletedTask;
        }
    }

    private sealed class InMemoryDialogPoolStore : IDialogPoolStore
    {
        private readonly Dictionary<(string Initiator, string Target, int Slot), PersistedDialogSlot> _slots = [];

        public Guid ServiceBrokerGuid { get; set; } = Guid.NewGuid();

        public int TryReadCount { get; private set; }

        public int UpsertCount { get; private set; }

        public int DeleteByInitiatorCount { get; private set; }

        public int DeleteSlotIfHandleMatchesCount { get; private set; }

        public int SlotCount => _slots.Count;

        public Task DeleteByConversationHandleAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            CancellationToken cancellationToken = default)
        {
            foreach (KeyValuePair<(string, string, int), PersistedDialogSlot> kvp in _slots.ToArray())
            {
                if (kvp.Value.ConversationHandle == conversationHandle)
                {
                    _slots.Remove(kvp.Key);
                }
            }

            return Task.CompletedTask;
        }

        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string initiatorService,
            string targetService,
            int slotIndex,
            CancellationToken cancellationToken = default)
        {
            TryReadCount++;
            _slots.TryGetValue((initiatorService, targetService, slotIndex), out PersistedDialogSlot? slot);
            return Task.FromResult(slot);
        }

        public Task<bool> TryInsertSlotAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string initiatorService,
            string targetService,
            int slotIndex,
            Guid conversationHandle,
            DateTime createdAtUtc,
            DateTime expiresAtUtc,
            int messageCount,
            CancellationToken cancellationToken = default)
        {
            var key = (initiatorService, targetService, slotIndex);
            if (_slots.ContainsKey(key))
            {
                return Task.FromResult(false);
            }

            if (OnBeforeTryInsert is { } callback)
            {
                callback(key);
                if (_slots.ContainsKey(key))
                {
                    return Task.FromResult(false);
                }
            }

            _slots[key] = new PersistedDialogSlot(
                conversationHandle,
                new DateTimeOffset(DateTime.SpecifyKind(createdAtUtc, DateTimeKind.Utc)),
                new DateTimeOffset(DateTime.SpecifyKind(expiresAtUtc, DateTimeKind.Utc)),
                messageCount);
            UpsertCount++;
            return Task.FromResult(true);
        }

        public Action<(string Initiator, string Target, int Slot)>? OnBeforeTryInsert { get; set; }

        public Task UpsertSlotAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string initiatorService,
            string targetService,
            int slotIndex,
            Guid conversationHandle,
            DateTime createdAtUtc,
            DateTime expiresAtUtc,
            int messageCount,
            CancellationToken cancellationToken = default)
        {
            UpsertCount++;
            _slots[(initiatorService, targetService, slotIndex)] = new PersistedDialogSlot(
                conversationHandle,
                new DateTimeOffset(DateTime.SpecifyKind(createdAtUtc, DateTimeKind.Utc)),
                new DateTimeOffset(DateTime.SpecifyKind(expiresAtUtc, DateTimeKind.Utc)),
                messageCount);
            return Task.CompletedTask;
        }

        public Task DeleteByInitiatorAsync(
            string schemaName,
            string initiatorService,
            CancellationToken cancellationToken = default)
        {
            DeleteByInitiatorCount++;
            foreach ((string Initiator, string Target, int Slot) key in _slots.Keys.Where(k => k.Initiator == initiatorService).ToArray())
            {
                _slots.Remove(key);
            }

            return Task.CompletedTask;
        }

        public Task DeleteSlotIfHandleMatchesAsync(
            string schemaName,
            string initiatorService,
            string targetService,
            int slotIndex,
            Guid conversationHandle,
            CancellationToken cancellationToken = default)
        {
            DeleteSlotIfHandleMatchesCount++;
            if (_slots.TryGetValue((initiatorService, targetService, slotIndex), out PersistedDialogSlot? existing)
                && existing.ConversationHandle == conversationHandle)
            {
                _slots.Remove((initiatorService, targetService, slotIndex));
            }

            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(
            string schemaName,
            string targetService,
            CancellationToken cancellationToken = default)
        {
            List<Guid> handles = [];
            foreach ((string Initiator, string Target, int Slot) key in _slots.Keys.Where(k => k.Target == targetService).ToArray())
            {
                handles.Add(_slots[key].ConversationHandle);
                _slots.Remove(key);
            }

            return Task.FromResult<IReadOnlyList<Guid>>(handles);
        }

        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(ServiceBrokerGuid);

        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(
            IReadOnlyList<Guid> conversationHandles,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlySet<Guid>>(new HashSet<Guid>(conversationHandles));

        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            IReadOnlySet<string> excludedRemoteTargetServices,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<Guid>>([]);

        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(
            IBrokerTransactionContext transaction,
            IReadOnlyList<string> serviceUris,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlySet<string>>(new HashSet<string>(serviceUris, StringComparer.OrdinalIgnoreCase));
    }

    private sealed class InMemorySubscriptionStore : ISubscriptionStore
    {
        private readonly List<SubscriptionDto> _rows = [];

        public int LoadIndexCount { get; private set; }

        public void Seed(string messageType, string subscriberService, string endpointName)
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            _rows.Add(new SubscriptionDto(messageType, subscriberService, endpointName, now, now));
        }

        public Task<IReadOnlyList<ReplacedBindingCount>> UpsertSubscriptionBindingsAsync(
            string schemaName,
            string endpointName,
            string subscriberService,
            IReadOnlyList<SubscriptionBinding> bindings,
            DateTime nowUtc,
            CancellationToken cancellationToken = default)
        {
            foreach (string messageType in bindings.Select(static b => b.MessageTypeUrn).Distinct())
            {
                _rows.RemoveAll(r => r.MessageType == messageType && r.SubscriberService == subscriberService);
            }

            _rows.AddRange(bindings.Select(b => new SubscriptionDto(
                b.MessageTypeUrn,
                subscriberService,
                endpointName,
                nowUtc,
                nowUtc,
                b.BindingKey,
                b.RoutingKeyPattern,
                b.HeaderFilters,
                b.HeaderMatchMode == HeaderMatchMode.All)));
            return Task.FromResult<IReadOnlyList<ReplacedBindingCount>>([]);
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
            string schemaName,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([.. _rows]);

        public Task<bool> DeleteSubscriptionAsync(
            string schemaName,
            string messageType,
            string subscriberService,
            string? bindingKey = null,
            CancellationToken cancellationToken = default)
        {
            int removed = _rows.RemoveAll(r => r.MessageType == messageType
                && r.SubscriberService == subscriberService
                && (bindingKey is null || r.BindingKey == bindingKey));
            return Task.FromResult(removed > 0);
        }

        public Task<int> DeleteSubscriptionsForServiceAsync(
            string schemaName,
            string subscriberService,
            CancellationToken cancellationToken = default)
        {
            int removed = _rows.RemoveAll(r => string.Equals(r.SubscriberService, subscriberService, StringComparison.OrdinalIgnoreCase));
            return Task.FromResult(removed);
        }

        public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexAsync(
            string schemaName,
            CancellationToken cancellationToken = default)
        {
            LoadIndexCount++;
            return Task.FromResult<IReadOnlyList<SubscriptionIndexEntry>>(
            [
                .. _rows.Select(static r => new SubscriptionIndexEntry(
                    r.MessageType,
                    r.SubscriberService,
                    r.BindingKey,
                    r.RoutingKeyPattern,
                    r.HeaderFilters,
                    r.MatchAllHeaders ? HeaderMatchMode.All : HeaderMatchMode.Any)),
            ]);
        }

        public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexOnTransactionAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            CancellationToken cancellationToken = default) =>
            LoadSubscriptionIndexAsync(schemaName, cancellationToken);
    }

    private sealed class InMemoryDelayedRetryStore(List<string>? callLog = null) : IDelayedRetryStore
    {
        private readonly Dictionary<Guid, DelayedRetryEntry> _entries = [];

        public List<Guid> DeletedHandles { get; } = [];

        public void Restore(Guid conversationHandle, DelayedRetryEntry entry) => _entries[conversationHandle] = entry;

        public Task InsertAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            string targetService,
            string? partitionKey,
            ReadOnlyMemory<byte> envelopeBody,
            DateTime scheduledAtUtc,
            DateTime dueAtUtc,
            int attemptNumber,
            CancellationToken cancellationToken = default)
        {
            _entries[conversationHandle] = new DelayedRetryEntry(targetService, partitionKey, envelopeBody);
            callLog?.Add($"Insert:{conversationHandle}");
            return Task.CompletedTask;
        }

        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            CancellationToken cancellationToken = default)
        {
            DeletedHandles.Add(conversationHandle);
            if (_entries.Remove(conversationHandle, out DelayedRetryEntry? entry))
            {
                return Task.FromResult<DelayedRetryEntry?>(entry);
            }

            return Task.FromResult<DelayedRetryEntry?>(null);
        }
    }

    private sealed class FlakyMessageDispatcher(int failCount) : IBrokerMessageDispatcher
    {
        private int _sendAttempts;
        private int _deliveredCount;

        public int SendAttempts => Volatile.Read(ref _sendAttempts);
        public int DeliveredCount => Volatile.Read(ref _deliveredCount);

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _sendAttempts) <= failCount)
            {
                throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
            }

            Interlocked.Increment(ref _deliveredCount);
            return Task.CompletedTask;
        }

        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));

        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
    }

    private sealed class HookedTransactionContext : IBrokerTransactionContext, ITransactionLifecycleHooks
    {
        private readonly List<(Action OnCommitted, Action? OnSavepointRollback)> _hooks = [];
        private readonly List<(string Name, int Count)> _markers = [];

        public void RegisterSavepointScopedHook(Action onCommitted, Action? onSavepointRollback = null) =>
            _hooks.Add((onCommitted, onSavepointRollback));

        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            (Action OnCommitted, Action? OnSavepointRollback)[] snapshot = [.. _hooks];
            _hooks.Clear();
            _markers.Clear();
            foreach ((Action onCommitted, _) in snapshot)
            {
                onCommitted();
            }

            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            _hooks.Clear();
            _markers.Clear();
            return Task.CompletedTask;
        }

        public Task SafeRollbackAsync() => RollbackAsync();

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            _markers.Add((savepointName, _hooks.Count));
            return Task.CompletedTask;
        }

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            int idx = _markers.FindLastIndex(m => string.Equals(m.Name, savepointName, StringComparison.OrdinalIgnoreCase));
            if (idx >= 0)
            {
                int targetCount = _markers[idx].Count;
                _markers.RemoveRange(idx, _markers.Count - idx);
                for (int i = _hooks.Count - 1; i >= targetCount; i--)
                {
                    _hooks[i].OnSavepointRollback?.Invoke();
                }

                _hooks.RemoveRange(targetCount, _hooks.Count - targetCount);
            }

            return Task.FromResult(true);
        }

        public ValueTask DisposeAsync()
        {
            _hooks.Clear();
            _markers.Clear();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FakeDynamicReplyTopologyStore : IDynamicReplyTopologyStore
    {
        public List<(string SchemaName, string QueueName, string ServiceUri, string ContractUri)> CreatedEndpoints { get; } = [];

        public List<(string SchemaName, string QueueName, string ServiceUri)> DroppedEndpoints { get; } = [];

        public Task CreateDynamicReplyEndpointAsync(
            string schemaName,
            string queueName,
            string serviceUri,
            string contractUri,
            CancellationToken cancellationToken = default)
        {
            CreatedEndpoints.Add((schemaName, queueName, serviceUri, contractUri));
            return Task.CompletedTask;
        }

        public Task TryDropDynamicReplyEndpointAsync(
            string schemaName,
            string queueName,
            string serviceUri,
            CancellationToken cancellationToken = default)
        {
            DroppedEndpoints.Add((schemaName, queueName, serviceUri));
            return Task.CompletedTask;
        }
    }

    private sealed class FakeTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "ut-fake-instance";

        public ITopologyModel CurrentModel => model;

        public bool IsInitialized => true;

        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(TopologyModel.BuildEndpointModel(model.ServicePrefix, endpointName, enableNativePoisonHandling));

        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class FakeBrokerMessageDispatcher(IDialogPool dialogPool, TopologyModel model) : IBrokerMessageDispatcher
    {
        public Task SendAsync(
            string endpointName,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendBatchAsync(
            IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendOnTransactionAsync(
            IBrokerTransactionContext transaction,
            string targetServiceUri,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            CancellationToken cancellationToken = default)
        {
            int slotIndex = dialogPool.SelectSlot(partitionKey, targetServiceUri);
            return dialogPool.SendWithRecoveryAsync(
                model,
                transaction,
                targetServiceUri,
                slotIndex,
                model.EnvelopeMessageTypeUri,
                envelopeUtf8Bytes,
                cancellationToken: cancellationToken);
        }

        public Task<PublishDispatchResult> PublishAsync(
            IReadOnlyList<string> messageTypes,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            MessageEnvelope? parsedEnvelope = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task PublishBatchAsync(
            IReadOnlyList<PublishBatchItem> messages,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<PublishDispatchResult> PublishOnTransactionAsync(
            IBrokerTransactionContext transaction,
            IReadOnlyList<string> messageTypes,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            MessageEnvelope? parsedEnvelope = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
