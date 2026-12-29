using System.Reflection;
using System.Text;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies canonical dialog-slot ordering across <see cref="BrokerEngine.PublishBatchAsync"/>,
/// <see cref="MessageSettlementProcessor"/> (mixed sends, publishes, immediate/deferred schedules,
/// dead-letters, authorization-before-send, single-publish multicast fast path), and
/// <see cref="EndpointDeadlockRecoveryGate"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SettlementCanonicalOrderingUnitTests
{
    private const string EventTypeA = "urn:message:unit:event-a:v1";
    private const string EventTypeB = "urn:message:unit:event-b:v1";
    private const string EventTypeUnsub = "urn:message:unit:event-unsub:v1";

    private static readonly string[] ExpectedPublishBatchOrder =
    [
        "lock:4",
        "mc://servicebroker.net/services/zeta:2,//servicebroker.net/services/alpha:2:a2",
        "mc://servicebroker.net/services/zeta:0,//servicebroker.net/services/alpha:0:a1",
        "single://servicebroker.net/services/alpha:0:b1",
    ];

    private static readonly string[] ExpectedRemainingCallbacks = ["good", "unowned"];
    private static readonly string[] ExpectedHealthyCallbacks = ["good-cb"];

    private static readonly string[] ExpectedSettlementMixedOrder =
    [
        "lock:3",
        "single://servicebroker.net/services/t2:1:cmd-t2-first",
        "single://servicebroker.net/services/t0:1:cmd-t0-first",
        "single://servicebroker.net/services/t2:1:cmd-t2-second",
        "mc://servicebroker.net/services/t2:1,//servicebroker.net/services/t1:1:evt-1",
        "single://servicebroker.net/services/t0:1:sched-imm-t0",
    ];

    private static readonly System.Text.Json.JsonSerializerOptions DlqTestJsonOptions = new()
    {
        PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.CamelCase,
        Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter(System.Text.Json.JsonNamingPolicy.CamelCase) },
    };

    private static readonly string[] ExpectedReplayOriginalOrder =
    [
        "//servicebroker.net/services/zeta:0:z-1",
        "//servicebroker.net/services/alpha:2:a-2",
        "//servicebroker.net/services/alpha:0:a-1",
    ];

    private static readonly string[] ExpectedMergedBatchOrder =
    [
        "send://servicebroker.net/services/t2:1:m0-t2",
        "send://servicebroker.net/services/t1:1:m0-t1",
        "send://servicebroker.net/services/t2:1:m1-t2",
        "send://servicebroker.net/services/t0:1:m1-t0",
    ];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task PublishBatchAsync_MultiEventOverlappingSubscribers_UsesCanonicalOrderPreservesFifoAndDoesNotDoubleCountUnsubscribed()
    {
        var trace = new List<string>();
        var dialogPool = new RecordingDialogPool
        {
            SlotResolver = static (pk, _) => pk switch
            {
                "pk-2" => 2,
                _ => 0,
            },
            Trace = trace,
        };
        var transport = new RecordingMulticastTransport { Trace = trace, DialogPool = dialogPool };
        var txFactory = new FakeTransactionFactory();
        var subRegistry = new FakeSubscriptionRegistry(new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal)
        {
            [EventTypeA] = ["//servicebroker.net/services/zeta", "//servicebroker.net/services/alpha"],
            [EventTypeB] = ["//servicebroker.net/services/alpha"],
        });
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(1),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(5),
        });
        var serializer = new SystemTextJsonMessageSerializer();
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            transport,
            subRegistry,
            dialogPool,
            options,
            serializer);
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            txFactory,
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options,
            timeProvider: new InstantDelayTimeProvider());

        // Deadlock on first multicast attempt triggers retry; all multi-subscriber publishes keep native multicast.
        transport.FailWithDeadlockOnMulticastNumber = 1;

        PublishBatchItem[] batch =
        [
            new([EventTypeA], Encoding.UTF8.GetBytes("a2"), "pk-2"),
            new([EventTypeA], Encoding.UTF8.GetBytes("a1"), "pk-0"),
            new([EventTypeUnsub], Encoding.UTF8.GetBytes("u1"), "pk-0"),
            new([EventTypeB], Encoding.UTF8.GetBytes("b1"), "pk-0"),
        ];

        await engine.PublishBatchAsync(batch, TestContext.CancellationToken);

        Assert.AreEqual(2, txFactory.BeginCount);
        Assert.AreEqual(1, txFactory.RollbackCount);
        Assert.AreEqual(1, txFactory.CommitCount);
        Assert.AreEqual(1, multicast.UnsubscribedPublishCount, "Deadlock retry must not double-count unsubscribed publishes.");
        Assert.AreEqual(2, transport.SucceededMulticastCallCount, "Each multi-subscriber event must stay a native multicast SEND even across distinct partition keys.");
        // First attempt logs lock:4 before failing multicast #1; retry logs lock:4 then the succeeded steps.
        Assert.AreEqual(2, transport.LockCallCount);
        CollectionAssert.AreEqual(
            (string[])["lock:4", .. ExpectedPublishBatchOrder],
            trace.ToArray());
    }

    [TestMethod]
    public async Task ProcessSettlementAsync_MixedSendsPublishesAndImmediateSchedules_OrdersCanonicallyAndDefersFutureSchedules()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        var fakeTime = new FixedTimeProvider(new DateTimeOffset(2026, 12, 28, 12, 0, 0, TimeSpan.Zero));
        var trace = new List<string>();
        var dialogPool = new RecordingDialogPool { SlotResolver = static (pk, _) => pk == "k" ? 1 : 3, Trace = trace };
        var transport = new RecordingMulticastTransport { Trace = trace, DialogPool = dialogPool };
        var scheduledService = new RecordingScheduledMessageService();
        var subRegistry = new FakeSubscriptionRegistry(new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal)
        {
            [EventTypeA] = ["//servicebroker.net/services/t2", "//servicebroker.net/services/t1"],
        });
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            Endpoints =
            {
                new EndpointTopologyDefinition("src"),
                new EndpointTopologyDefinition("t0"),
                new EndpointTopologyDefinition("t1"),
                new EndpointTopologyDefinition("t2"),
            },
        });
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            transport,
            subRegistry,
            dialogPool,
            options,
            serializer);
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            new FakeTransactionFactory(),
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options,
            timeProvider: fakeTime);
        using var pipelineState = new ReceivePipelineState(options);
        var processor = new MessageSettlementProcessor(
            engine,
            transport,
            engine,
            scheduledService,
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(new UnusedDelayedRetryStore(), transport, serializer),
            new PoisonMessageGuard(),
            pipelineState,
            new AllowAllAuthorizer(),
            NullLogger<MessageSettlementProcessor>.Instance,
            fakeTime);

        ReadOnlyMemory<byte> schedImmBytes = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new DummyPayload("sched-imm-t0"), registry, "src"));
        ReadOnlyMemory<byte> schedFutureBytes = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new DummyPayload("sched-future-t1"), registry, "src"));

        var ack = new DeliveryAckPayload(
            DeliveryId: "d-1",
            DownstreamSends:
            [
                new DownstreamSendItem("t2", "k", Encoding.UTF8.GetBytes("cmd-t2-first")),
                new DownstreamSendItem("t0", "k", Encoding.UTF8.GetBytes("cmd-t0-first")),
                new DownstreamSendItem("t2", "k", Encoding.UTF8.GetBytes("cmd-t2-second")),
            ],
            DownstreamPublishes:
            [
                new DownstreamPublishItem([EventTypeA], "k", Encoding.UTF8.GetBytes("evt-1"), null),
            ],
            ResponseEnvelopeJsonUtf8: ReadOnlyMemory<byte>.Empty,
            DownstreamSchedules:
            [
                new DownstreamScheduleItem(Guid.Empty, ScheduledMessageOperationKind.Send, "t0", "k", [], schedImmBytes, fakeTime.GetUtcNow(), null),
                new DownstreamScheduleItem(Guid.Empty, ScheduledMessageOperationKind.Send, "t1", "k", [], schedFutureBytes, fakeTime.GetUtcNow().AddSeconds(10), null),
            ]);

        var msg = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 1);
        var tx = new FakeTransactionContext();
        SettlementOutcome outcome = await processor.ProcessSettlementAsync(
            engine.CurrentModel.Endpoints[0],
            tx,
            msg,
            parsedEnvelope: null,
            redeliveryAttempt: 0,
            savepointName: "sb_msg_0",
            deliveryId: "d-1",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.Ack, Ack: ack, Nack: null),
            new CreditWindow(1),
            new HashSet<Guid>(),
            TestContext.CancellationToken);

        Assert.IsTrue(outcome.CommitMessage);
        Assert.IsFalse(outcome.RollbackOuterTransaction);
        Assert.AreEqual(1, scheduledService.Commands.Count, "Only future schedule should go through ScheduleOnTransactionAsync.");
        Assert.AreEqual("t1", scheduledService.Commands[0].EndpointName);
        CollectionAssert.AreEqual(ExpectedSettlementMixedOrder, trace.ToArray());
    }

    [TestMethod]
    public async Task BatchSettlementPlan_MergesOppositeOrderMessagesIntoSingleCanonicalOrder()
    {
        var dialogPool = new RecordingDialogPool { SlotResolver = static (_, _) => 1 };
        var subRegistry = new FakeSubscriptionRegistry(new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal));
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            Endpoints =
            {
                new EndpointTopologyDefinition("src"),
                new EndpointTopologyDefinition("t0"),
                new EndpointTopologyDefinition("t1"),
                new EndpointTopologyDefinition("t2"),
            },
        });
        var serializer = new SystemTextJsonMessageSerializer();
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            new UnusedTransport(),
            subRegistry,
            dialogPool,
            options,
            serializer);
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            new FakeTransactionFactory(),
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options);
        using var pipelineState = new ReceivePipelineState(options);
        var processor = new MessageSettlementProcessor(
            engine,
            new UnusedTransport(),
            engine,
            new RecordingScheduledMessageService(),
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(new UnusedDelayedRetryStore(), new UnusedTransport(), serializer),
            new PoisonMessageGuard(),
            pipelineState,
            new AllowAllAuthorizer(),
            NullLogger<MessageSettlementProcessor>.Instance);

        var plan = new BatchSettlementPlan();
        var tx = new FakeTransactionContext();
        var msg0 = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 1);
        var msg1 = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 2, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 2);

        _ = await processor.PrepareSettlementAsync(
            engine.CurrentModel.Endpoints[0],
            tx,
            msg0,
            null,
            0,
            "sb_msg_0",
            "d-0",
            false,
            new DeliverySettlement(SettlementKind.Ack, new DeliveryAckPayload("d-0", [new("t2", "k", Encoding.UTF8.GetBytes("m0-t2")), new("t1", "k", Encoding.UTF8.GetBytes("m0-t1"))], [], ReadOnlyMemory<byte>.Empty), null),
            new CreditWindow(2),
            plan,
            TestContext.CancellationToken);
        _ = await processor.PrepareSettlementAsync(
            engine.CurrentModel.Endpoints[0],
            tx,
            msg1,
            null,
            0,
            "sb_msg_1",
            "d-1",
            false,
            new DeliverySettlement(SettlementKind.Ack, new DeliveryAckPayload("d-1", [new("t2", "k", Encoding.UTF8.GetBytes("m1-t2")), new("t0", "k", Encoding.UTF8.GetBytes("m1-t0"))], [], ReadOnlyMemory<byte>.Empty), null),
            new CreditWindow(2),
            plan,
            TestContext.CancellationToken);

        Assert.AreEqual(0, dialogPool.SentItems.Count, "PrepareSettlementAsync must not execute SQL sends before ExecuteBatchPlanAsync.");

        await processor.ExecuteBatchPlanAsync(tx, plan, new HashSet<Guid>(), TestContext.CancellationToken);

        string[] actual = dialogPool.SentItems
            .Select(static s => $"send:{s.TargetServiceUri}:{s.SlotIndex}:{Encoding.UTF8.GetString(s.Body.Span)}")
            .ToArray();
        CollectionAssert.AreEqual(ExpectedMergedBatchOrder, actual);
    }

    [TestMethod]
    public async Task SinglePublishAck_PreservesNativeMulticastFastPath()
    {
        var dialogPool = new RecordingDialogPool { SlotResolver = static (_, _) => 0 };
        var transport = new RecordingMulticastTransport();
        var subRegistry = new FakeSubscriptionRegistry(new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal)
        {
            [EventTypeA] = ["//servicebroker.net/services/t0", "//servicebroker.net/services/t1"],
        });
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            Endpoints =
            {
                new EndpointTopologyDefinition("src"),
                new EndpointTopologyDefinition("t0"),
                new EndpointTopologyDefinition("t1"),
            },
        });
        var serializer = new SystemTextJsonMessageSerializer();
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            transport,
            subRegistry,
            dialogPool,
            options,
            serializer);
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            new FakeTransactionFactory(),
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options);
        using var pipelineState = new ReceivePipelineState(options);
        var processor = new MessageSettlementProcessor(
            engine,
            transport,
            engine,
            new RecordingScheduledMessageService(),
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(new UnusedDelayedRetryStore(), transport, serializer),
            new PoisonMessageGuard(),
            pipelineState,
            new AllowAllAuthorizer(),
            NullLogger<MessageSettlementProcessor>.Instance);

        var ack = new DeliveryAckPayload(
            "d-single",
            [],
            [new DownstreamPublishItem([EventTypeA], "k", Encoding.UTF8.GetBytes("evt"), null)],
            ReadOnlyMemory<byte>.Empty);

        _ = await processor.ProcessSettlementAsync(
            engine.CurrentModel.Endpoints[0],
            new FakeTransactionContext(),
            new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 1),
            null,
            0,
            "sb_msg_0",
            "d-single",
            false,
            new DeliverySettlement(SettlementKind.Ack, ack, null),
            new CreditWindow(1),
            new HashSet<Guid>(),
            TestContext.CancellationToken);

        Assert.AreEqual(1, transport.MulticastCallCount, "Single-publish ACK must keep native SQL multicast SEND.");
        Assert.AreEqual(2, transport.LastMulticastHandleCount);
    }

    [TestMethod]
    public void EndpointDeadlockRecoveryGate_ActivatesOnDeadlockAndResetsOnCommit()
    {
        using var gate = new EndpointDeadlockRecoveryGate();
        Assert.IsFalse(gate.IsRecovering);
        Assert.AreEqual(0, gate.ConsecutiveDeadlocks);

        Assert.AreEqual(1, gate.NotifyDeadlock());
        Assert.IsTrue(gate.IsRecovering);
        Assert.AreEqual(2, gate.NotifyDeadlock());
        Assert.AreEqual(2, gate.ConsecutiveDeadlocks);

        gate.EnsureRecovering();
        Assert.AreEqual(2, gate.ConsecutiveDeadlocks, "EnsureRecovering must not double-increment.");

        for (int i = 1; i < EndpointDeadlockRecoveryGate.DefaultRecoveryCommitWindow; i++)
        {
            gate.NotifyCommitSucceeded();
            Assert.AreEqual(0, gate.ConsecutiveDeadlocks);
            Assert.IsTrue(gate.IsRecovering, $"Single-flight recovery must stay active until {EndpointDeadlockRecoveryGate.DefaultRecoveryCommitWindow} consecutive clean commits.");
        }

        gate.NotifyCommitSucceeded();
        Assert.IsFalse(gate.IsRecovering);
        Assert.AreEqual(0, gate.ConsecutiveDeadlocks);
    }

    [TestMethod]
    public async Task PublishBatchAsync_UnorderedAndSamePartitionEvents_UsesNativeMulticastSendPerEvent()
    {
        var dialogPool = new RecordingDialogPool { SlotResolver = static (pk, _) => pk == "k" ? 2 : 0 };
        var transport = new RecordingMulticastTransport { DialogPool = dialogPool };
        var subRegistry = new FakeSubscriptionRegistry(new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal)
        {
            [EventTypeA] =
            [
                "//servicebroker.net/services/s0",
                "//servicebroker.net/services/s1",
                "//servicebroker.net/services/s2",
                "//servicebroker.net/services/s3",
                "//servicebroker.net/services/s4",
            ],
        });
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
        });
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            transport,
            subRegistry,
            dialogPool,
            options,
            new SystemTextJsonMessageSerializer());
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            new FakeTransactionFactory(),
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options);

        PublishBatchItem[] batch = Enumerable.Range(0, 6)
            .Select(static i => new PublishBatchItem([EventTypeA], Encoding.UTF8.GetBytes($"e{i}"), PartitionKey: null))
            .ToArray();

        await engine.PublishBatchAsync(batch, TestContext.CancellationToken);

        Assert.AreEqual(6, transport.MulticastCallCount, "Expected 1 native multicast SEND per event.");
        Assert.AreEqual(0, dialogPool.SentItems.Count, "Must not flatten multicast publishes into individual sends.");
        Assert.AreEqual(6, multicast.MulticastSqlSendCount);
    }

    [TestMethod]
    public void CanonicalSendBatchBuilder_MixedPublishAndSend_PreservesMulticastAndOriginalOrder()
    {
        var b = new CanonicalSendBatchBuilder();
        b.AddSend("//s/t1", 0, "m", Encoding.UTF8.GetBytes("first"));
        b.AddMulticastPublish([("//s/t0", 0), ("//s/t1", 0), ("//s/t2", 0)], "m", Encoding.UTF8.GetBytes("second"));
        b.AddSend("//s/t2", 1, "m", Encoding.UTF8.GetBytes("third"));

        CanonicalExecutionStep[] steps = b.BuildExecutionPlan();
        Assert.AreEqual(3, steps.Length);
        Assert.AreEqual(1, steps[0].Targets.Length);
        Assert.AreEqual("//s/t1", steps[0].Targets[0].TargetServiceUri);
        Assert.AreEqual("first", Encoding.UTF8.GetString(steps[0].Targets[0].PayloadBytes.Span));
        Assert.AreEqual(3, steps[1].Targets.Length);
        Assert.AreEqual("second", Encoding.UTF8.GetString(steps[1].Targets[0].PayloadBytes.Span));
        Assert.AreEqual(1, steps[2].Targets.Length);
        Assert.AreEqual("//s/t2", steps[2].Targets[0].TargetServiceUri);
    }

    [TestMethod]
    public void CanonicalSendBatchBuilder_LargeBatches_CompletesQuicklyInLinearOrder()
    {
        var sendsBuilder = new CanonicalSendBatchBuilder();
        for (int i = 0; i < 5_000; i++)
        {
            sendsBuilder.AddSend("//s/t0", i % 16, "m", ReadOnlyMemory<byte>.Empty);
        }

        CanonicalExecutionStep[] sendSteps = sendsBuilder.BuildExecutionPlan();
        Assert.AreEqual(5_000, sendSteps.Length);

        var pubBuilder = new CanonicalSendBatchBuilder();
        for (int i = 0; i < 3_000; i++)
        {
            int slot = i % 16;
            var targets = Enumerable.Range(0, 10)
                .Select(s => ($"//s/p{s}", slot))
                .ToArray();
            pubBuilder.AddMulticastPublish(targets, "m", ReadOnlyMemory<byte>.Empty);
        }

        CanonicalExecutionStep[] pubSteps = pubBuilder.BuildExecutionPlan();
        Assert.AreEqual(3_000, pubSteps.Length);
        Assert.IsTrue(pubSteps.All(static step => step.Targets.Length == 10));
    }

    [TestMethod]
    public void SqlServiceBrokerTransport_SortHandlesForSqlLocking_UsesSqlGuidOrderAndDeduplicates()
    {
        // SqlGuid compares bytes 10..15 first (big-endian), whereas Guid.CompareTo compares bytes 0..3 first.
        var gLowDotNetHighSql = new Guid("00000001-0000-0000-0000-0000000000ff");
        var gHighDotNetLowSql = new Guid("ffffffff-0000-0000-0000-000000000001");
        Assert.IsLessThan(0, gLowDotNetHighSql.CompareTo(gHighDotNetLowSql));
        Assert.IsGreaterThan(0, new System.Data.SqlTypes.SqlGuid(gLowDotNetHighSql).CompareTo(new System.Data.SqlTypes.SqlGuid(gHighDotNetLowSql)));

        Guid[] sorted = SqlServiceBrokerTransport.SortHandlesForSqlLocking([
            Guid.Empty,
            gLowDotNetHighSql,
            gHighDotNetLowSql,
            gLowDotNetHighSql,
            Guid.Empty,
        ]);

        CollectionAssert.AreEqual(new[] { gHighDotNetLowSql, gLowDotNetHighSql }, sorted);
    }

    [TestMethod]
    public async Task MulticastPublishEndpoint_SubscribersExceedingMaxMulticastBatchSize_PreLocksAllHandlesBeforeFirstChunk()
    {
        var trace = new List<string>();
        var dialogPool = new RecordingDialogPool { SlotResolver = static (_, _) => 0, Trace = trace };
        var transport = new RecordingMulticastTransport { Trace = trace, DialogPool = dialogPool };
        var subRegistry = new FakeSubscriptionRegistry(new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal)
        {
            [EventTypeA] =
            [
                "//servicebroker.net/services/s4",
                "//servicebroker.net/services/s2",
                "//servicebroker.net/services/s0",
                "//servicebroker.net/services/s3",
                "//servicebroker.net/services/s1",
            ],
        });
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            MaxMulticastBatchSize = 2,
        });
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            transport,
            subRegistry,
            dialogPool,
            options,
            new SystemTextJsonMessageSerializer());
        var model = TopologyModel.Build(options.Value.ToTopologyOptions());

        _ = await multicast.PublishOnTransactionAsync(
            model,
            new FakeTransactionContext(),
            [EventTypeA],
            Encoding.UTF8.GetBytes("chunked"),
            "k",
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(1, transport.LockCallCount, "Chunked publish must pre-lock all handles once across all chunks.");
        Assert.AreEqual(5, transport.LastLockedHandleCount, "LockConversationsAsync must receive all 5 subscriber handles.");
        Assert.AreEqual(3, transport.MulticastCallCount, "5 subscribers with chunk size 2 must emit 3 multicast SENDs (2+2+1).");
        Assert.AreEqual("lock:5", trace[0], "LockConversationsAsync must run before the first multicast chunk.");
    }

    [TestMethod]
    public void BatchSettlementPlan_TryRemoveOwnerOperations_RemovesOpsAndCallbacksAndProtectsQuarantine()
    {
        var ownerBad = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 1);
        var ownerGood = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 2, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 2);
        var ownerQuarantined = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 3, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 3);

        var plan = new BatchSettlementPlan();
        var callbacksRun = new List<string>();
        plan.DeferredSchedules.Add(new BatchSettlementPlan.DeferredScheduleOperation(
            new ScheduleMessageCommand(Guid.Empty, ScheduledMessageOperationKind.Send, "bad", null, [], Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow.AddSeconds(5)),
            ownerBad));
        plan.DeferredSchedules.Add(new BatchSettlementPlan.DeferredScheduleOperation(
            new ScheduleMessageCommand(Guid.Empty, ScheduledMessageOperationKind.Send, "good", null, [], Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow.AddSeconds(5)),
            ownerGood));
        plan.DelayedRedeliveries.Add(new BatchSettlementPlan.DelayedRedeliveryOperation(
            TopologyModel.BuildEndpointModel("//servicebroker.net", "src"),
            new MessageEnvelope
            {
                MessageId = Guid.NewGuid(),
                MessageType = EventTypeA,
                MessageTypes = [EventTypeA],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "//servicebroker.net/services/src",
                Payload = System.Text.Json.JsonDocument.Parse("{}").RootElement.Clone(),
            },
            5,
            1,
            ownerBad));
        plan.ConversationReplies.Add(new BatchSettlementPlan.ConversationReplyOperation(ownerBad.ConversationHandle, Encoding.UTF8.GetBytes("bad"), ownerBad));
        plan.ConversationReplies.Add(new BatchSettlementPlan.ConversationReplyOperation(ownerGood.ConversationHandle, Encoding.UTF8.GetBytes("good"), ownerGood));
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send, "//servicebroker.net/services/ok", null, "k", Encoding.UTF8.GetBytes("bad"), null, ownerBad));
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send, "//servicebroker.net/services/ok", null, "k", Encoding.UTF8.GetBytes("good"), null, ownerGood));
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.PoisonQuarantine, null, null, null, ReadOnlyMemory<byte>.Empty, null, ownerQuarantined));
        plan.AddPostCommitCallback(() => callbacksRun.Add("bad"), ownerBad);
        plan.AddPostCommitCallback(() => callbacksRun.Add("good"), ownerGood);
        plan.AddPostCommitCallback(() => callbacksRun.Add("unowned"));

        Assert.IsTrue(plan.TryRemoveOwnerOperations(ownerBad));
        Assert.IsFalse(plan.TryRemoveOwnerOperations(ownerQuarantined), "Must refuse to remove an owner already marked for PoisonQuarantine.");

        Assert.HasCount(1, plan.DeferredSchedules);
        Assert.AreEqual(ownerGood.MessageSequenceNumber, plan.DeferredSchedules[0].OwnerMessage.MessageSequenceNumber);
        Assert.IsEmpty(plan.DelayedRedeliveries);
        Assert.HasCount(1, plan.ConversationReplies);
        Assert.AreEqual(ownerGood.MessageSequenceNumber, plan.ConversationReplies[0].OwnerMessage.MessageSequenceNumber);
        Assert.HasCount(2, plan.OutgoingOperations);
        Assert.IsFalse(plan.OutgoingOperations.Any(op => op.OwnerMessage.MessageSequenceNumber == ownerBad.MessageSequenceNumber));

        plan.InvokePostCommitCallbacks();
        CollectionAssert.AreEqual(ExpectedRemainingCallbacks, callbacksRun);
    }

    [TestMethod]
    public async Task EndpointReceiveWorker_MessageTooLargeDuringBatchPlan_SavepointQuarantinesOwnerAndPreservesHealthyCallbacks()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            MaxMessageSizeBytes = 100,
            Endpoints =
            {
                new EndpointTopologyDefinition("src", EnableNativePoisonMessageHandling: true),
                new EndpointTopologyDefinition("ok"),
            },
        });
        var dialogPool = new RecordingDialogPool();
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            new UnusedTransport(),
            new FakeSubscriptionRegistry([]),
            dialogPool,
            options,
            serializer);
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            new FakeTransactionFactory(),
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options);
        using var pipelineState = new ReceivePipelineState(options);
        var processor = new MessageSettlementProcessor(
            engine,
            new UnusedTransport(),
            engine,
            new RecordingScheduledMessageService(),
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(new UnusedDelayedRetryStore(), new UnusedTransport(), serializer),
            new PoisonMessageGuard(),
            pipelineState,
            new AllowAllAuthorizer(),
            NullLogger<MessageSettlementProcessor>.Instance);
        var worker = new EndpointReceiveWorker(
            engine,
            new FakeTransactionFactory(),
            new UnusedTransport(),
            options,
            serializer,
            new ServiceBrokerSystemMessageHandler(new UnusedTransport()),
            new PoisonMessageGuard(),
            processor,
            pipelineState);

        var msgBad = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 10, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 10);
        var msgGood = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 11, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 11);
        var callbacksRun = new List<string>();

        var plan = new BatchSettlementPlan();
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send, "//servicebroker.net/services/ok", null, "k", Encoding.UTF8.GetBytes(new string('x', 200)), null, msgBad));
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send, "//servicebroker.net/services/ok", null, "k", Encoding.UTF8.GetBytes("good-small"), null, msgGood));
        plan.AddPostCommitCallback(() => callbacksRun.Add("bad-cb"), msgBad);
        plan.AddPostCommitCallback(() => callbacksRun.Add("good-cb"), msgGood);

        var tx = new SavepointRecordingTransactionContext();
        MethodInfo method = typeof(EndpointReceiveWorker).GetMethod("ExecuteBatchPlanAndCommitAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var task = (Task)method.Invoke(
            worker,
            [
                engine.CurrentModel.Endpoints.Single(e => e.EndpointName == "src"),
                tx,
                plan,
                new HashSet<Guid>(),
                new List<(Guid, long)> { (msgBad.ConversationHandle, 10), (msgGood.ConversationHandle, 11) },
                new List<ReceivedBrokerMessage> { msgBad, msgGood },
                TestContext.CancellationToken,
            ])!;
        await task;

        Assert.AreEqual(2, tx.SavepointCount, "Must create sb_batch_plan savepoint before each attempt.");
        Assert.AreEqual(1, tx.SavepointRollbackCount, "Must roll back to sb_batch_plan once for the oversized message.");
        Assert.AreEqual(1, tx.CommitCount, "Must commit once without outer rollback.");
        Assert.AreEqual(0, tx.RollbackCount, "Must not perform an outer rollback.");
        Assert.AreEqual(1L, pipelineState.QuarantinedPoisonCount, "Oversized message must be quarantined.");
        CollectionAssert.AreEqual(ExpectedHealthyCallbacks, callbacksRun, "Bad message callbacks must be removed while healthy callbacks run.");
        Assert.IsTrue(dialogPool.SentItems.Any(s => s.TargetServiceUri.EndsWith("/ok", StringComparison.Ordinal)), "Healthy send must commit.");
        Assert.IsTrue(dialogPool.SentItems.Any(s => s.TargetServiceUri.EndsWith("/src/dlq", StringComparison.Ordinal)), "Bad message must route to DLQ.");

        // If TryRollbackToSavepointAsync returns false, MessageTooLargeException must propagate.
        var failingRollbackTx = new SavepointRecordingTransactionContext { FailSavepointRollback = true };
        var plan2 = new BatchSettlementPlan();
        plan2.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send, "//servicebroker.net/services/ok", null, "k", Encoding.UTF8.GetBytes(new string('y', 200)), null, msgBad));
        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(() =>
            (Task)method.Invoke(
                worker,
                [
                    engine.CurrentModel.Endpoints.Single(e => e.EndpointName == "src"),
                    failingRollbackTx,
                    plan2,
                    new HashSet<Guid>(),
                    new List<(Guid, long)> { (msgBad.ConversationHandle, 10) },
                    new List<ReceivedBrokerMessage> { msgBad },
                    TestContext.CancellationToken,
                ])!);

        // If a PoisonQuarantine operation itself throws MessageTooLargeException, it must rethrow immediately.
        dialogPool.ThrowMessageTooLargeOnTarget = "//servicebroker.net/services/src/dlq";
        var plan3 = new BatchSettlementPlan();
        plan3.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.PoisonQuarantine,
            null,
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            null,
            msgBad,
            engine.CurrentModel.Endpoints.Single(e => e.EndpointName == "src"),
            new ReceivedBrokerMessage(msgBad.ConversationHandle, msgBad.ConversationGroupId, 12, "t", Encoding.UTF8.GetBytes("quarantine"), "s", "c", 12),
            DeadLetterReason.PoisonMessageQuarantined,
            new FaultMetadata("ex", "boom", null, 1, 0, "host"),
            1));
        var tx3 = new SavepointRecordingTransactionContext();
        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(() =>
            (Task)method.Invoke(
                worker,
                [
                    engine.CurrentModel.Endpoints.Single(e => e.EndpointName == "src"),
                    tx3,
                    plan3,
                    new HashSet<Guid>(),
                    new List<(Guid, long)> { (msgBad.ConversationHandle, 12) },
                    new List<ReceivedBrokerMessage> { msgBad },
                    TestContext.CancellationToken,
                ])!);
        Assert.AreEqual(0, tx3.SavepointRollbackCount, "Must not loop when PoisonQuarantine itself throws MessageTooLargeException.");
    }

    private sealed class SavepointRecordingTransactionContext : IBrokerTransactionContext
    {
        public int SavepointCount { get; private set; }
        public int SavepointRollbackCount { get; private set; }
        public int CommitCount { get; private set; }
        public int RollbackCount { get; private set; }
        public bool FailSavepointRollback { get; set; }

        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            CommitCount++;
            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            RollbackCount++;
            return Task.CompletedTask;
        }

        public Task SafeRollbackAsync()
        {
            RollbackCount++;
            return Task.CompletedTask;
        }

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            SavepointCount++;
            return Task.CompletedTask;
        }

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            if (FailSavepointRollback)
            {
                return Task.FromResult(false);
            }

            SavepointRollbackCount++;
            return Task.FromResult(true);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_ExecuteBatchPlanAsync_AttributesPhase1AndPhase2FailuresToOwner()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            Endpoints =
            {
                new EndpointTopologyDefinition("src"),
                new EndpointTopologyDefinition("ok"),
            },
        });
        var dialogPool = new RecordingDialogPool();
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            new UnusedTransport(),
            new FakeSubscriptionRegistry([]),
            dialogPool,
            options,
            serializer);
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            new FakeTransactionFactory(),
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options);
        using var pipelineState = new ReceivePipelineState(options);
        var failingSchedule = new RecordingScheduledMessageService { FailEndpoint = "bad-sched" };
        var processor = new MessageSettlementProcessor(
            engine,
            new UnusedTransport(),
            engine,
            failingSchedule,
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(new UnusedDelayedRetryStore(), new UnusedTransport(), serializer),
            new PoisonMessageGuard(),
            pipelineState,
            new AllowAllAuthorizer(),
            NullLogger<MessageSettlementProcessor>.Instance);

        var msgGood = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 1);
        var msgBadP1 = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 2, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 2);

        // Phase 1 failure attributes FailingOwnerMessage to msgBadP1.
        var p1Plan = new BatchSettlementPlan();
        p1Plan.DeferredSchedules.Add(new BatchSettlementPlan.DeferredScheduleOperation(
            new ScheduleMessageCommand(Guid.Empty, ScheduledMessageOperationKind.Send, "bad-sched", null, [], Encoding.UTF8.GetBytes("{}"), DateTimeOffset.UtcNow.AddSeconds(10)),
            msgBadP1));
        p1Plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send,
            "//servicebroker.net/services/ok",
            null,
            null,
            Encoding.UTF8.GetBytes("good"),
            null,
            msgGood));

        _ = await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            processor.ExecuteBatchPlanAsync(new FakeTransactionContext(), p1Plan, new HashSet<Guid>(), TestContext.CancellationToken));
        Assert.AreEqual(msgBadP1.MessageSequenceNumber, p1Plan.FailingOwnerMessage?.MessageSequenceNumber);

        // Phase 2 failure attributes FailingOwnerMessage to msgBadP2.
        var msgBadP2 = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 3, "t", ReadOnlyMemory<byte>.Empty, "s", "c", 3);
        dialogPool.FailToken = "poison-p2";
        var p2Plan = new BatchSettlementPlan();
        p2Plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send,
            "//servicebroker.net/services/ok",
            null,
            "k",
            Encoding.UTF8.GetBytes("good"),
            null,
            msgGood));
        p2Plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            BatchSettlementPlan.PlannedOutgoingKind.Send,
            "//servicebroker.net/services/ok",
            null,
            "k",
            Encoding.UTF8.GetBytes("poison-p2"),
            null,
            msgBadP2));

        _ = await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            processor.ExecuteBatchPlanAsync(new FakeTransactionContext(), p2Plan, new HashSet<Guid>(), TestContext.CancellationToken));
        Assert.AreEqual(msgBadP2.MessageSequenceNumber, p2Plan.FailingOwnerMessage?.MessageSequenceNumber);
    }

    [TestMethod]
    public async Task DeadLetterManagementService_ReplayDeadLettersAsync_SendsInCanonicalOrderAndRetriesOn1205()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        var dialogPool = new RecordingDialogPool
        {
            SlotResolver = static (pk, _) => pk == "pk-2" ? 2 : 0,
            FailWithDeadlockOnSendNumber = 1,
        };
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            Endpoints =
            {
                new EndpointTopologyDefinition("alpha"),
                new EndpointTopologyDefinition("zeta"),
            },
        });
        var txFactory = new FakeTransactionFactory();
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            new UnusedTransport(),
            new FakeSubscriptionRegistry([]),
            dialogPool,
            options,
            serializer);
        using var engine = new BrokerEngine(
            new UnusedSqlConnectionFactory(),
            txFactory,
            new TopologyProvisioner(new UnusedSqlConnectionFactory()),
            dialogPool,
            multicast,
            options,
            timeProvider: new InstantDelayTimeProvider());

        byte[] dlqZ = CreateDlqEntryBytes(serializer, registry, "zeta", "pk-0", "z-1");
        byte[] dlqA2 = CreateDlqEntryBytes(serializer, registry, "alpha", "pk-2", "a-2");
        byte[] dlqA1 = CreateDlqEntryBytes(serializer, registry, "alpha", "pk-0", "a-1");

        var dlqMessages = new[]
        {
            new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, engine.CurrentModel.DlqMessageTypeUri, dlqZ, "//s/zeta/dlq", "c", 1),
            new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 2, engine.CurrentModel.DlqMessageTypeUri, dlqA2, "//s/alpha/dlq", "c", 2),
            new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 3, engine.CurrentModel.DlqMessageTypeUri, dlqA1, "//s/alpha/dlq", "c", 3),
        };
        var transport = new StubReceiveTransport(dlqMessages);
        var store = new StubDlqStore(dlqZ);
        var service = new DeadLetterManagementService(
            engine,
            engine,
            txFactory,
            store,
            transport,
            new ServiceBrokerSystemMessageHandler(transport),
            new DeadLetterRouter(dialogPool),
            serializer,
            Options.Create(new ManagementOptions { ReadOnlyMode = false }),
            new InstantDelayTimeProvider());

        DeadLetterReplayResponse resp = await service.ReplayDeadLettersAsync(
            "alpha",
            new DeadLetterReplayRequest(MaxCount: 10),
            TestContext.CancellationToken);

        Assert.AreEqual(3, resp.ReplayedCount);
        Assert.AreEqual(2, txFactory.BeginCount, "Must retry replay transaction after SQL 1205.");
        Assert.AreEqual(1, txFactory.RollbackCount);
        Assert.AreEqual(1, txFactory.CommitCount);

        string[] actual = dialogPool.SentItems
            .Select(s =>
            {
                MessageEnvelope env = serializer.DeserializeEnvelope(s.Body);
                var payload = (DummyPayload)serializer.DeserializePayload(env.Payload, typeof(DummyPayload))!;
                return $"{s.TargetServiceUri}:{s.SlotIndex}:{payload.Label}";
            })
            .ToArray();
        CollectionAssert.AreEqual(ExpectedReplayOriginalOrder, actual);
    }

    private static byte[] CreateDlqEntryBytes(
        SystemTextJsonMessageSerializer serializer,
        MessageTypeRegistry registry,
        string endpointName,
        string partitionKey,
        string label)
    {
        MessageEnvelope env = serializer.CreateEnvelope(new DummyPayload(label), registry, "src") with
        {
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.PartitionKey] = partitionKey,
            },
        };
        var dlq = new DeadLetterEnvelope(
            DeadLetterEnvelope.CurrentVersion,
            DateTimeOffset.UtcNow,
            DeadLetterReason.RetryExhausted,
            endpointName,
            $"//servicebroker.net/services/{endpointName}",
            Guid.NewGuid(),
            1,
            new FaultMetadata(typeof(InvalidOperationException).FullName!, "boom", null, 1, 0, "host"),
            env,
            null);
        return System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(dlq, DlqTestJsonOptions);
    }

    [MessageType("urn:message:unit:dummy-payload:v1")]
    private sealed record DummyPayload(string Label);

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class InstantDelayTimeProvider : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new Timer(_ => callback(state), null, TimeSpan.Zero, Timeout.InfiniteTimeSpan);
    }

    private sealed class FakeDeadlockException()
        : Exception("Deadlock victim (1205)."), ISqlErrorCodeProvider
    {
        public int SqlErrorNumber => SqlErrorNumbers.DeadlockVictim;
    }

    private sealed class RecordingDialogPool : IDialogPool
    {
        private int _sendCount;
        private readonly Dictionary<Guid, (string TargetServiceUri, int SlotIndex)> _handles = [];
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public int FailWithDeadlockOnSendNumber { get; set; }
        public string? FailToken { get; set; }
        public string? ThrowMessageTooLargeOnTarget { get; set; }
        public Func<string?, string?, int>? SlotResolver { get; set; }
        public List<string>? Trace { get; set; }
        public List<(string TargetServiceUri, int SlotIndex, ReadOnlyMemory<byte> Body)> SentItems { get; } = [];

        public (string TargetServiceUri, int SlotIndex) LookupHandle(Guid handle) => _handles[handle];
        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => SlotResolver?.Invoke(partitionKey, targetServiceOrEndpoint) ?? 0;
        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            Guid h = Guid.NewGuid();
            _handles[h] = (targetServiceUri, slotIndex);
            return Task.FromResult(new CachedDialogSlot(h, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddHours(1), 0));
        }
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _sendCount) == FailWithDeadlockOnSendNumber)
            {
                throw new FakeDeadlockException();
            }

            if (FailToken is not null && Encoding.UTF8.GetString(messageBody.Span).Contains(FailToken, StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"Simulated Phase 2 failure for '{FailToken}'.");
            }

            if (ThrowMessageTooLargeOnTarget is not null
                && string.Equals(targetServiceUri, ThrowMessageTooLargeOnTarget, StringComparison.OrdinalIgnoreCase))
            {
                throw new MessageTooLargeException(messageBody.Length, 100);
            }

            SentItems.Add((targetServiceUri, slotIndex, messageBody));
            if (Trace is not null)
            {
                string bodyText = targetServiceUri.EndsWith("/t0", StringComparison.Ordinal) && messageBody.Length > 30
                    ? "sched-imm-t0"
                    : Encoding.UTF8.GetString(messageBody.Span);
                Trace.Add($"single:{targetServiceUri}:{slotIndex}:{bodyText}");
            }

            return Task.CompletedTask;
        }
        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) => Task.FromResult(0);
    }

    private sealed class RecordingScheduledMessageService : IScheduledMessageService
    {
        public string? FailEndpoint { get; set; }
        public List<ScheduleMessageCommand> Commands { get; } = [];
        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default)
        {
            if (FailEndpoint is not null && string.Equals(command.EndpointName, FailEndpoint, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException($"Simulated Phase 1 failure for '{FailEndpoint}'.");
            }

            Commands.Add(command);
            return Task.FromResult(new ScheduledMessageResult(Guid.NewGuid(), Guid.NewGuid(), command.ScheduledEnqueueTimeUtc, false));
        }
        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    private sealed class RecordingMulticastTransport : IServiceBrokerTransport
    {
        public int FailWithDeadlockOnMulticastNumber { get; set; }
        public int MulticastCallCount { get; private set; }
        public int SucceededMulticastCallCount { get; private set; }
        public int LastMulticastHandleCount { get; private set; }
        public int LockCallCount { get; private set; }
        public int LastLockedHandleCount { get; private set; }
        public List<string>? Trace { get; set; }
        public RecordingDialogPool? DialogPool { get; set; }
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            MulticastCallCount++;
            LastMulticastHandleCount = conversationHandles.Count;
            if (MulticastCallCount == FailWithDeadlockOnMulticastNumber)
            {
                throw new FakeDeadlockException();
            }

            SucceededMulticastCallCount++;
            if (Trace is not null && DialogPool is not null)
            {
                string targets = string.Join(",", conversationHandles.Select(h =>
                {
                    (string uri, int slot) = DialogPool.LookupHandle(h);
                    return $"{uri}:{slot}";
                }));
                Trace.Add($"mc:{targets}:{Encoding.UTF8.GetString(messageBody.Span)}");
            }

            return Task.CompletedTask;
        }
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default)
        {
            LockCallCount++;
            LastLockedHandleCount = conversationHandles.Count;
            Trace?.Add($"lock:{conversationHandles.Count}");
            return Task.CompletedTask;
        }
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    private sealed class StubReceiveTransport(IReadOnlyList<ReceivedBrokerMessage> messages) : IServiceBrokerTransport
    {
        private readonly HashSet<IBrokerTransactionContext> _deliveredTransactions = [];
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default)
        {
            if (!_deliveredTransactions.Add(transaction))
            {
                return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
            }

            return Task.FromResult(messages);
        }
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class StubDlqStore(byte[] sampleBody) : IDeadLetterQueueStore
    {
        public Task<DeadLetterPeekBatch> PeekAsync(string schemaName, string dlqQueueName, string dlqMessageTypeUri, int maxMatches, int maxScanCount, long maxScanBytes, Func<DeadLetterQueueEntry, bool>? predicate = null, CancellationToken cancellationToken = default)
        {
            var entry = new DeadLetterQueueEntry(Guid.NewGuid(), 1, dlqMessageTypeUri, sampleBody);
            bool matched = predicate is null || predicate(entry);
            return Task.FromResult(new DeadLetterPeekBatch(matched ? [entry] : [], ScannedCount: 1, HasMore: false));
        }

        public Task<bool> ServiceExistsAsync(IBrokerTransactionContext transaction, string serviceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }

    private sealed class FakeSubscriptionRegistry(Dictionary<string, IReadOnlyList<string>> map) : ISubscriptionRegistry
    {
        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }
        public Task UpsertSubscriptionBindingsAsync(string schemaName, string subscriberServiceUri, string endpointName, IReadOnlyList<SubscriptionBinding> bindings, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, Func<MessageRoutingContext> getRoutingContext, CancellationToken cancellationToken = default)
        {
            foreach (string mt in messageTypes)
            {
                if (map.TryGetValue(mt, out IReadOnlyList<string>? subscribers))
                {
                    return Task.FromResult(subscribers);
                }
            }

            return Task.FromResult<IReadOnlyList<string>>([]);
        }
        public void InvalidateCache()
        {
        }
        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);
        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) => Task.FromResult(false);
        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) => Task.FromResult(0);
    }

    private sealed class AllowAllAuthorizer : IBrokerAuthorizer
    {
        public void Authorize(BrokerPrincipal principal, BrokerAclOperation operation, string? target)
        {
        }
        public bool HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation) => true;
        public void AuthorizeAllMessageTypes(BrokerPrincipal principal, BrokerAclOperation operation, IReadOnlyList<string> messageTypes)
        {
        }
        public void AuthorizeFaultPublish(BrokerPrincipal principal, string endpointName, IReadOnlyList<string> messageTypes)
        {
        }
    }

    private sealed class FakeTransactionFactory : IBrokerTransactionFactory
    {
        public int BeginCount { get; private set; }
        public int CommitCount { get; private set; }
        public int RollbackCount { get; private set; }
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default)
        {
            BeginCount++;
            return ValueTask.FromResult<IBrokerTransactionContext>(new FakeTransactionContext(this));
        }
        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            action(new SettlementCanonicalOrderingUnitTests.FakeTransactionContext(), cancellationToken);
        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            action(new SettlementCanonicalOrderingUnitTests.FakeTransactionContext(), cancellationToken);
        private sealed class FakeTransactionContext(FakeTransactionFactory owner) : IBrokerTransactionContext
        {
            public Task CommitAsync(CancellationToken cancellationToken = default)
            {
                owner.CommitCount++;
                return Task.CompletedTask;
            }
            public Task RollbackAsync(CancellationToken cancellationToken = default)
            {
                owner.RollbackCount++;
                return Task.CompletedTask;
            }
            public Task SafeRollbackAsync()
            {
                owner.RollbackCount++;
                return Task.CompletedTask;
            }
            public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class FakeTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class UnusedSqlConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public string DescribeTarget() => "fake/unused";
    }

    private sealed class UnusedDialogPoolStore : IDialogPoolStore
    {
        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    private sealed class UnusedDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime createdAtUtc, DateTime dueAtUtc, int redeliveryAttempt, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    private sealed class UnusedTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }
}
