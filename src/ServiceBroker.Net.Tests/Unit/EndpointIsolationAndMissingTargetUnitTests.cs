using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Grpc.Core;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Focused unit tests for Option 1 missing-endpoint handling across exception mapping,
/// multicast publish warning rate-limiting, outbox per-endpoint isolation, test harness opt-in
/// enforcement, dead-letter custom fallback, and delayed-retry target removal preservation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class EndpointIsolationAndMissingTargetUnitTests
{
    private static readonly int[] ExpectedPublishSplitCounts = [3, 1, 1, 1];
    private static readonly string[] ExpectedHealthyOnly = ["healthy-ep"];
    private static readonly string[] ExpectedAlternatingHealthy = ["ep-1:2", "ep-2:2"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void EndpointNotFoundException_RoundTripsThroughGrpcAndMapsTo404InManagementFilter()
    {
        var original = new EndpointNotFoundException("orders", "//servicebroker.net/services/orders");
        Assert.Contains("orders", original.Message, StringComparison.Ordinal);
        Assert.Contains("consumer", original.Message, StringComparison.OrdinalIgnoreCase);

        RpcException? rpc = BrokerGrpcService.MapToRpcException(original);
        Assert.IsNotNull(rpc);
        Assert.AreEqual(StatusCode.NotFound, rpc.StatusCode);
        Assert.AreEqual("orders", rpc.Trailers.GetValue(BrokerGrpcService.EndpointNotFoundMetadataKey));

        Exception mapped = GrpcRpcExceptionMapper.Translate(rpc, "Failed to send");
        Assert.IsInstanceOfType<EndpointNotFoundException>(mapped);
        Assert.AreEqual("orders", ((EndpointNotFoundException)mapped).EndpointName);

        // Fallback parsing when trailer is absent.
        var noTrailerRpc = new RpcException(new Status(StatusCode.NotFound, "Endpoint 'billing' does not exist."));
        Exception fallbackMapped = GrpcRpcExceptionMapper.Translate(noTrailerRpc, "Failed to send");
        Assert.IsInstanceOfType<EndpointNotFoundException>(fallbackMapped);
        Assert.AreEqual("billing", ((EndpointNotFoundException)fallbackMapped).EndpointName);
    }

    [TestMethod]
    public async Task ManagementApiExceptionFilter_EndpointNotFoundException_Returns404ProblemDetails()
    {
        var filter = new ManagementApiExceptionFilter();
        var httpContext = new DefaultHttpContext();
        var invocation = new DefaultEndpointFilterInvocationContext(httpContext);

        object? result = await filter.InvokeAsync(
            invocation,
            _ => ValueTask.FromException<object?>(new EndpointNotFoundException("orders")));

        ProblemHttpResult problem = Assert.IsInstanceOfType<ProblemHttpResult>(result);
        Assert.AreEqual(StatusCodes.Status404NotFound, problem.StatusCode);
        Assert.AreEqual("Resource not found", problem.ProblemDetails.Title);
        Assert.Contains("orders", problem.ProblemDetails.Detail ?? string.Empty, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task MulticastPublishEndpoint_SkipsMissingSubscriberAndRateLimitsWarningToOnePerMinute()
    {
        var time = new AdvancingTimeProvider();
        using var logProvider = new RecordingLoggerProvider();
        TopologyModel model = TopologyModel.Build(new TopologyOptions { SchemaName = "sb" });
        string liveUri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "live-ep");
        string goneUri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "gone-ep");

        var pool = new MissingAwareDialogPool(goneUri);
        var transport = new RecordingTransport();
        using ILoggerFactory loggerFactory = LoggerFactory.Create(b => b.AddProvider(logProvider));
        var multicast = new MulticastPublishEndpoint(
            new EmptyDialogPoolStore(),
            transport,
            new FixedSubscriptionRegistry([liveUri, goneUri]),
            pool,
            Options.Create(new SqlServerTransportOptions()),
            new SystemTextJsonMessageSerializer(),
            loggerFactory.CreateLogger<MulticastPublishEndpoint>(),
            time);

        var tx = new FakeTx();
        PublishDispatchResult r1 = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], "{}"u8.ToArray(), null, null, TestContext.CancellationToken);
        Assert.AreEqual(1, r1.SubscriberCount);
        Assert.HasCount(1, transport.MulticastCalls);

        // Within 1 minute: still only 1 warning.
        time.Advance(TimeSpan.FromSeconds(30));
        _ = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], "{}"u8.ToArray(), null, null, TestContext.CancellationToken);
        Assert.AreEqual(1, logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.PublishSubscriberEndpointNotFound));

        // Past 1 minute: warning fires again.
        time.Advance(TimeSpan.FromSeconds(35));
        _ = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], "{}"u8.ToArray(), null, null, TestContext.CancellationToken);
        Assert.AreEqual(2, logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.PublishSubscriberEndpointNotFound));
    }

    [TestMethod]
    public void OutboxDeliveryBatcher_KeepsMixedSendEndpointsMergedAndSeparatesPublish()
    {
        DateTime now = DateTime.UtcNow;
        OutboxMessageRecord[] records =
        [
            CreateOutboxRecord(1, OutboxOperationKind.Send, "ep-a", now),
            CreateOutboxRecord(2, OutboxOperationKind.Send, "ep-b", now),
            CreateOutboxRecord(3, OutboxOperationKind.Publish, string.Empty, now),
            CreateOutboxRecord(4, OutboxOperationKind.Publish, string.Empty, now),
        ];

        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> chunks = OutboxDeliveryBatcher.BuildChunks(records, maxBatchPayloadBytes: 1_000_000);
        Assert.HasCount(2, chunks);
        Assert.HasCount(2, chunks[0]);
        Assert.AreEqual("ep-a", chunks[0][0].EndpointName);
        Assert.AreEqual("ep-b", chunks[0][1].EndpointName);
        Assert.HasCount(2, chunks[1]);
    }

    [TestMethod]
    public async Task OutboxDeliveryService_EndpointNotFound_SplitsMixedBatchWithoutBlockingHealthyEndpoints()
    {
        await using var conn = new SqliteConnection("Data Source=:memory:");
        await conn.OpenAsync(TestContext.CancellationToken);

        var time = new AdvancingTimeProvider();
        var deliveredEndpoints = new List<string>();
        var sendAttempts = new List<string>();
        var dispatcher = new CustomDispatcher(batch =>
        {
            sendAttempts.Add(string.Join(",", batch.Select(static m => m.EndpointName)));
            PreparedOutgoingEnvelope? missing = batch.FirstOrDefault(static m => m.EndpointName == "missing-ep");
            if (missing is not null)
            {
                throw new EndpointNotFoundException("missing-ep");
            }

            foreach (PreparedOutgoingEnvelope item in batch)
            {
                deliveredEndpoints.Add(item.EndpointName);
            }

            return Task.CompletedTask;
        });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(time);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<UnitOutboxDbContext>(o => o.UseSqlite(conn));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<UnitOutboxDbContext>(o =>
            {
                o.UseGenericPolling();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
                o.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(5);
                o.DeliveryRetryMaxDelay = TimeSpan.FromSeconds(10);
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using (AsyncServiceScope scope = sp.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<UnitOutboxDbContext>();
            await db.Database.EnsureCreatedAsync(TestContext.CancellationToken);
            DateTime now = time.GetUtcNow().UtcDateTime;
            db.Set<OutboxMessage>().AddRange(
                CreatePendingOutbox(OutboxOperationKind.Send, "missing-ep", now),
                CreatePendingOutbox(OutboxOperationKind.Send, "healthy-ep", now),
                CreatePendingOutbox(OutboxOperationKind.Send, "missing-ep", now));
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var delivery = sp.GetRequiredService<OutboxDeliveryService<UnitOutboxDbContext>>();
        int delivered = await delivery.DeliverNextBatchAsync(TestContext.CancellationToken);
        Assert.AreEqual(1, delivered);
        CollectionAssert.AreEqual(ExpectedHealthyOnly, deliveredEndpoints);
        // 1 mixed call fails with missing-ep, then only healthy-ep is sent (missing-ep is never retried in-batch).
        Assert.HasCount(2, sendAttempts);
        Assert.AreEqual("missing-ep,healthy-ep,missing-ep", sendAttempts[0]);
        Assert.AreEqual("healthy-ep", sendAttempts[1]);
    }

    [TestMethod]
    public async Task OutboxDeliveryService_AlternatingMixedBatch_SplitsAndDeliversAllHealthyGroups()
    {
        await using var conn = new SqliteConnection("Data Source=:memory:");
        await conn.OpenAsync(TestContext.CancellationToken);

        var time = new AdvancingTimeProvider();
        var deliveredGroups = new List<string>();
        var dispatcher = new CustomDispatcher(batch =>
        {
            if (batch.Any(static m => m.EndpointName == "missing-ep"))
            {
                throw new EndpointNotFoundException("missing-ep");
            }

            deliveredGroups.Add($"{batch[0].EndpointName}:{batch.Count}");
            return Task.CompletedTask;
        });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(time);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<UnitOutboxDbContext>(o => o.UseSqlite(conn));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<UnitOutboxDbContext>(o =>
            {
                o.UseGenericPolling();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
                o.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(5);
                o.DeliveryRetryMaxDelay = TimeSpan.FromSeconds(10);
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using (AsyncServiceScope scope = sp.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<UnitOutboxDbContext>();
            await db.Database.EnsureCreatedAsync(TestContext.CancellationToken);
            DateTime now = time.GetUtcNow().UtcDateTime;
            db.Set<OutboxMessage>().AddRange(
                CreatePendingOutbox(OutboxOperationKind.Send, "ep-1", now),
                CreatePendingOutbox(OutboxOperationKind.Send, "missing-ep", now),
                CreatePendingOutbox(OutboxOperationKind.Send, "ep-2", now),
                CreatePendingOutbox(OutboxOperationKind.Send, "missing-ep", now),
                CreatePendingOutbox(OutboxOperationKind.Send, "ep-1", now),
                CreatePendingOutbox(OutboxOperationKind.Send, "ep-2", now));
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var delivery = sp.GetRequiredService<OutboxDeliveryService<UnitOutboxDbContext>>();
        int delivered = await delivery.DeliverNextBatchAsync(TestContext.CancellationToken);
        Assert.AreEqual(4, delivered);
        CollectionAssert.AreEqual(ExpectedAlternatingHealthy, deliveredGroups);
    }

    [TestMethod]
    public async Task InMemoryTestHarness_RequireRegisteredEndpoints_ThrowsOnMissingSendRequestAndAlternate()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            configure: null,
            configureHarness: opt =>
            {
                opt.RequireRegisteredEndpoints = true;
                opt.AlternateEndpoint = "missing-alt";
            });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ITestHarness harness = sp.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint missingEp = await harness.Bus.GetSendEndpointAsync("unregistered", TestContext.CancellationToken);
            await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => missingEp.SendAsync(new UnitCmd("1"), TestContext.CancellationToken));

            IRequestClient<UnitReq> reqClient = harness.Bus.CreateRequestClient<UnitReq>("unregistered", TimeSpan.FromSeconds(2));
            await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => reqClient.GetResponseAsync<UnitRep>(new UnitReq("1"), TestContext.CancellationToken));

            await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => harness.Bus.PublishAsync(new UnitEvent("1"), TestContext.CancellationToken));
        }
        finally
        {
            await harness.StopAsync(TestContext.CancellationToken);
        }
    }

    [TestMethod]
    public async Task DeadLetterRouter_MissingCustomDeadLetterEndpoint_FallsBackToOwnDlqAndLogsEvent3007()
    {
        using var logProvider = new RecordingLoggerProvider();
        TopologyModel model = TopologyModel.Build(new TopologyOptions
        {
            SchemaName = "sb",
            Endpoints =
            {
                new EndpointTopologyDefinition("src", DeadLetterEndpoint: "gone-dlq"),
                new EndpointTopologyDefinition("gone-dlq"),
            },
        });
        EndpointTopologyModel ep = model.Endpoints.Single(static e => e.EndpointName == "src");
        string missingCustomUri = TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, "gone-dlq");
        var pool = new MissingAwareDialogPool(missingCustomUri);
        using ILoggerFactory loggerFactory = LoggerFactory.Create(b => b.AddProvider(logProvider));
        var router = new DeadLetterRouter(pool, loggerFactory.CreateLogger<DeadLetterRouter>());
        var msg = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, model.EnvelopeMessageTypeUri, "{}"u8.ToArray(), ep.ServiceUri, model.MessagingContractUri, 1);
        var fault = new FaultMetadata("System.Exception", "fail", null, 0, 0, "host");

        await router.SendToDeadLetterAsync(model, ep, new FakeTx(), msg, null, DeadLetterReason.RetryExhausted, fault, TestContext.CancellationToken);

        Assert.Contains(ep.DeadLetterServiceUri, pool.SentTargets);
        Assert.AreEqual(1, logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.DeadLetterCustomEndpointNotFoundFallback));
        Assert.AreEqual(1, logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.MessageDeadLettered));
        Assert.AreEqual(0, logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.MessageDeadLetteredToCustomEndpoint));
    }

    [TestMethod]
    public async Task MulticastPublishEndpoint_RemembersMissingSubscriberProbesInOneBatchAndRecoversImmediately()
    {
        TopologyModel model = TopologyModel.Build(new TopologyOptions { SchemaName = "sb" });
        string liveUri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "live-ep");
        string gone1Uri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "gone-1");
        string gone2Uri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "gone-2");

        var store = new ConfigurableDialogPoolStore();
        var pool = new MissingAwareDialogPool(gone1Uri, gone2Uri);
        var transport = new RecordingTransport();
        var multicast = new MulticastPublishEndpoint(
            store,
            transport,
            new FixedSubscriptionRegistry([liveUri, gone1Uri, gone2Uri]),
            pool,
            Options.Create(new SqlServerTransportOptions()),
            new SystemTextJsonMessageSerializer());
        var tx = new FakeTx();

        // 1. Cold discovery calls AcquireSlotForTransactionAsync for gone-1 and gone-2, then remembers both.
        PublishDispatchResult r1 = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], "{}"u8.ToArray(), null, null, TestContext.CancellationToken);
        Assert.AreEqual(1, r1.SubscriberCount);
        Assert.AreEqual(0, store.ExistenceProbeCalls);
        int acquireAfterCold = pool.AcquireCalls;

        // 2. Second publish checks BOTH missing subscribers in ONE GetExistingServiceUrisAsync call and avoids AcquireSlot for them.
        PublishDispatchResult r2 = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], "{}"u8.ToArray(), null, null, TestContext.CancellationToken);
        Assert.AreEqual(1, r2.SubscriberCount);
        Assert.AreEqual(1, store.ExistenceProbeCalls);
        Assert.AreEqual(2, store.LastProbedCount);
        Assert.AreEqual(1, pool.AcquireCalls - acquireAfterCold);

        // 3. When gone-1 returns, the very next publish delivers to both live-ep and gone-1 (no TTL delay).
        pool.RemoveMissing(gone1Uri);
        store.ExistingUris.Add(gone1Uri);
        PublishDispatchResult r3 = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], "{}"u8.ToArray(), null, null, TestContext.CancellationToken);
        Assert.AreEqual(2, r3.SubscriberCount);
        Assert.AreEqual(2, store.ExistenceProbeCalls);
    }

    [TestMethod]
    public async Task MulticastPublishEndpoint_AllSubscribersMissing_RoutesToAlternateRespectingHopLimitAndFaultSkip()
    {
        using var logProvider = new RecordingLoggerProvider();
        using ILoggerFactory loggerFactory = LoggerFactory.Create(b => b.AddProvider(logProvider));
        var serializer = new SystemTextJsonMessageSerializer();
        TopologyModel model = TopologyModel.Build(new TopologyOptions { SchemaName = "sb" });
        string gone1Uri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "gone-1");
        string gone2Uri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "gone-2");
        string altUri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "alt-ep");

        var store = new ConfigurableDialogPoolStore();
        var pool = new MissingAwareDialogPool(gone1Uri, gone2Uri);
        var transport = new RecordingTransport();
        var multicast = new MulticastPublishEndpoint(
            store,
            transport,
            new FixedSubscriptionRegistry([gone1Uri, gone2Uri]),
            pool,
            Options.Create(new SqlServerTransportOptions { AlternateEndpoint = "alt-ep", MaxAlternateRoutingHops = 3 }),
            serializer,
            loggerFactory.CreateLogger<MulticastPublishEndpoint>());
        var tx = new FakeTx();

        MessageEnvelope env = new()
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:ev:v1",
            MessageTypes = ["urn:message:ut:ev:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "unit",
            Headers = new Dictionary<string, string>(),
            Payload = serializer.SerializePayload(new UnitEvent("1"), typeof(UnitEvent)),
        };

        // 1. Direct publish with all subscribers missing -> routed to alt-ep.
        PublishDispatchResult r1 = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], serializer.SerializeEnvelope(env), null, env, TestContext.CancellationToken);
        Assert.IsTrue(r1.RoutedToAlternate);
        Assert.AreEqual("alt-ep", r1.AlternateEndpoint);
        Assert.Contains(altUri, pool.SentTargets);

        // 2. Hop limit enforced when all subscribers are missing.
        MessageEnvelope hop3Env = env with { Headers = new Dictionary<string, string> { [ServiceBrokerHeaders.AlternateHops] = "3" } };
        PublishDispatchResult r2 = await multicast.PublishOnTransactionAsync(model, tx, ["urn:message:ut:ev:v1"], serializer.SerializeEnvelope(hop3Env), null, hop3Env, TestContext.CancellationToken);
        Assert.IsFalse(r2.RoutedToAlternate);
        Assert.IsTrue(logProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.AlternateRoutingLoopPrevented));

        // 3. Planned path with alt-ep missing for a fault event logs 1016 once and zero new 1014.
        int event1014Before = logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.PublishRoutedToAlternate);
        var faultPool = new MissingAwareDialogPool(altUri);
        var faultMulticast = new MulticastPublishEndpoint(
            new EmptyDialogPoolStore(),
            new RecordingTransport(),
            new FixedSubscriptionRegistry([]),
            faultPool,
            Options.Create(new SqlServerTransportOptions { AlternateEndpoint = "alt-ep" }),
            serializer,
            loggerFactory.CreateLogger<MulticastPublishEndpoint>());
        string faultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn("urn:message:ut:ev:v1");
        MessageEnvelope faultEnv = env with
        {
            MessageType = faultUrn,
            MessageTypes = [faultUrn, Fault.MessageTypeUrn],
            Headers = new Dictionary<string, string> { [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault },
        };
        var builder = new CanonicalSendBatchBuilder();
        await faultMulticast.PlanPublishOnTransactionAsync(model, tx, builder, [faultUrn, Fault.MessageTypeUrn], serializer.SerializeEnvelope(faultEnv), null, faultEnv, null, TestContext.CancellationToken);
        CanonicalExecutionStep[] steps = builder.BuildExecutionPlan();
        Assert.HasCount(1, steps);
        Assert.IsTrue(steps[0].Targets[0].SkipIfEndpointNotFound);
        steps[0].Targets[0].OnSkippedMissingEndpoint?.Invoke(new EndpointNotFoundException("alt-ep", altUri));
        steps[0].Targets[0].OnSkippedMissingEndpoint?.Invoke(new EndpointNotFoundException("alt-ep", altUri));
        builder.InvokePostCommitCallbacks();
        Assert.AreEqual(1, logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.FaultNotRoutedToAlternate));
        Assert.AreEqual(event1014Before, logProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.PublishRoutedToAlternate));
    }

    [TestMethod]
    public async Task ExecuteCanonicalPlanAsync_SingleTargetInMissingSetWithoutFallbackOrSkip_ThrowsEndpointNotFound()
    {
        string missingUri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "missing-ep");
        IOptions<SqlServerTransportOptions> options = Options.Create(new SqlServerTransportOptions { SchemaName = "sb" });
        var connFactory = new UnusedSqlConnectionFactory();
        var txFactory = new UnusedTxFactory();
        var transport = new RecordingTransport();
        var provisioner = new TopologyProvisioner(connFactory);
        var pool = new SlotAwareMissingDialogPool(missingUri, missingSlot: 0);
        var multicast = new MulticastPublishEndpoint(
            new EmptyDialogPoolStore(),
            transport,
            new FixedSubscriptionRegistry([]),
            pool,
            options,
            new SystemTextJsonMessageSerializer());
        using var engine = new BrokerEngine(connFactory, txFactory, provisioner, pool, multicast, options);

        var owner1 = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, "//servicebroker.net/v1/messages/envelope", "{}"u8.ToArray(), "//servicebroker.net/services/src", "//servicebroker.net/v1/contracts/messaging", 1);
        var steps = new CanonicalExecutionStep[]
        {
            new([new CanonicalDialogSend(missingUri, 0, "//servicebroker.net/v1/messages/envelope", "{}"u8.ToArray(), null, 0, SkipIfEndpointNotFound: true)], owner1),
            new([new CanonicalDialogSend(missingUri, 1, "//servicebroker.net/v1/messages/envelope", "{}"u8.ToArray(), null, 1, SkipIfEndpointNotFound: false)], owner1),
        };

        ReceivedBrokerMessage? lastOwner = null;
        EndpointNotFoundException ex = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
            () => ((ICanonicalTransactionDispatcher)engine).ExecuteCanonicalPlanAsync(
                new FakeTx(),
                steps,
                owner => lastOwner = owner,
                TestContext.CancellationToken));

        Assert.AreEqual("missing-ep", ex.EndpointName);
        Assert.AreEqual(missingUri, ex.TargetServiceUri);
        Assert.AreEqual(owner1, lastOwner);
    }

    [TestMethod]
    public async Task OutboxDeliveryService_PublishChunkWithOneUndeliverableEvent_SplitsAndDeliversHealthyEvents()
    {
        await using var conn = new SqliteConnection("Data Source=:memory:");
        await conn.OpenAsync(TestContext.CancellationToken);

        var time = new AdvancingTimeProvider();
        var deliveredTypes = new List<string>();
        var publishCalls = new List<int>();
        var dispatcher = new CustomDispatcher(
            onSendBatch: static _ => Task.CompletedTask,
            onPublishBatch: batch =>
            {
                publishCalls.Add(batch.Count);
                if (batch.Any(static m => m.PrimaryMessageType == "urn:message:ut:unroutable:v1"))
                {
                    throw new EndpointNotFoundException("missing-alt");
                }

                deliveredTypes.AddRange(batch.Select(static m => m.PrimaryMessageType));
                return Task.CompletedTask;
            });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(time);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<UnitOutboxDbContext>(o => o.UseSqlite(conn));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<UnitOutboxDbContext>(o =>
            {
                o.UseGenericPolling();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
                o.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(5);
                o.DeliveryRetryMaxDelay = TimeSpan.FromSeconds(10);
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using (AsyncServiceScope scope = sp.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<UnitOutboxDbContext>();
            await db.Database.EnsureCreatedAsync(TestContext.CancellationToken);
            DateTime now = time.GetUtcNow().UtcDateTime;
            OutboxMessage badRow = CreatePendingOutbox(OutboxOperationKind.Publish, string.Empty, now);
            badRow.PrimaryMessageType = "urn:message:ut:unroutable:v1";
            badRow.MessageTypesJson = "[\"urn:message:ut:unroutable:v1\"]";

            db.Set<OutboxMessage>().AddRange(
                CreatePendingOutbox(OutboxOperationKind.Publish, string.Empty, now),
                badRow,
                CreatePendingOutbox(OutboxOperationKind.Publish, string.Empty, now));
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        var delivery = sp.GetRequiredService<OutboxDeliveryService<UnitOutboxDbContext>>();
        int delivered = await delivery.DeliverNextBatchAsync(TestContext.CancellationToken);
        Assert.AreEqual(2, delivered);
        Assert.HasCount(2, deliveredTypes);
        // 1 mixed publish chunk fails, then 3 singleton calls isolate only the bad event.
        CollectionAssert.AreEqual(ExpectedPublishSplitCounts, publishCalls);

        await using (AsyncServiceScope verifyScope = sp.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<UnitOutboxDbContext>();
            List<OutboxMessage> pending = await db.Set<OutboxMessage>()
                .Where(static m => m.DeliveredAtUtc == null)
                .ToListAsync(TestContext.CancellationToken);
            Assert.HasCount(1, pending);
            Assert.AreEqual("urn:message:ut:unroutable:v1", pending[0].PrimaryMessageType);
            Assert.AreEqual(1, pending[0].AttemptCount);
        }
    }

    [TestMethod]
    public void BatchSettlementPlan_FindOwnersWithPlannedSendTo_MatchesOnlySendAndIgnoresPublish()
    {
        const string targetUri = "//servicebroker.net/services/missing-target";
        const string otherUri = "//servicebroker.net/services/healthy-target";

        var ownerSend1 = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, "//servicebroker.net/v1/messages/envelope", "{}"u8.ToArray(), "//servicebroker.net/services/src", "//servicebroker.net/v1/contracts/messaging", 1);
        var ownerSend2 = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 2, "//servicebroker.net/v1/messages/envelope", "{}"u8.ToArray(), "//servicebroker.net/services/src", "//servicebroker.net/v1/contracts/messaging", 2);
        var ownerPub = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 3, "//servicebroker.net/v1/messages/envelope", "{}"u8.ToArray(), "//servicebroker.net/services/src", "//servicebroker.net/v1/contracts/messaging", 3);
        var ownerOther = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 4, "//servicebroker.net/v1/messages/envelope", "{}"u8.ToArray(), "//servicebroker.net/services/src", "//servicebroker.net/v1/contracts/messaging", 4);

        var plan = new BatchSettlementPlan();
        // ownerSend1 has two sends to targetUri (must be deduplicated).
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(BatchSettlementPlan.PlannedOutgoingKind.Send, targetUri, null, null, ReadOnlyMemory<byte>.Empty, null, ownerSend1));
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(BatchSettlementPlan.PlannedOutgoingKind.Send, targetUri.ToUpperInvariant(), null, null, ReadOnlyMemory<byte>.Empty, null, ownerSend1));
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(BatchSettlementPlan.PlannedOutgoingKind.Send, targetUri, null, null, ReadOnlyMemory<byte>.Empty, null, ownerSend2));
        // Publish pointing at targetUri must NOT match.
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(BatchSettlementPlan.PlannedOutgoingKind.Publish, targetUri, null, null, ReadOnlyMemory<byte>.Empty, null, ownerPub));
        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(BatchSettlementPlan.PlannedOutgoingKind.Send, otherUri, null, null, ReadOnlyMemory<byte>.Empty, null, ownerOther));

        List<ReceivedBrokerMessage> matched = plan.FindOwnersWithPlannedSendTo(targetUri);
        Assert.HasCount(2, matched);
        Assert.AreEqual(ownerSend1, matched[0]);
        Assert.AreEqual(ownerSend2, matched[1]);
    }

    [MessageType("urn:message:ut-iso:cmd:v1")]
    private sealed record UnitCmd(string Id);

    [MessageType("urn:message:ut-iso:ev:v1")]
    private sealed record UnitEvent(string Id);

    [MessageType("urn:message:ut-iso:req:v1")]
    private sealed record UnitReq(string Id);

    [MessageType("urn:message:ut-iso:rep:v1")]
    private sealed record UnitRep(string Id);

    private sealed class UnitOutboxDbContext(DbContextOptions<UnitOutboxDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.AddServiceBrokerOutboxInboxEntities();
    }

    private sealed class FakeTx : IBrokerTransactionContext
    {
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class MissingAwareDialogPool(params string[] missingServiceUris) : IDialogPool
    {
        private readonly HashSet<string> _missing = new(missingServiceUris, StringComparer.OrdinalIgnoreCase);
        public int AcquireCalls { get; private set; }
        public List<string> SentTargets { get; } = [];
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public void RemoveMissing(string serviceUri) => _missing.Remove(serviceUri);
        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;
        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            AcquireCalls++;
            if (_missing.Contains(targetServiceUri))
            {
                throw new EndpointNotFoundException("missing", targetServiceUri);
            }

            return Task.FromResult(new CachedDialogSlot(Guid.NewGuid(), DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddHours(1), 0));
        }

        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            if (_missing.Contains(targetServiceUri))
            {
                throw new EndpointNotFoundException("missing", targetServiceUri);
            }

            SentTargets.Add(targetServiceUri);
            return Task.CompletedTask;
        }

        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) => Task.FromResult(0);
    }

    private sealed class FixedSubscriptionRegistry(IReadOnlyList<string> subscribers) : ISubscriptionRegistry
    {
        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }

        public Task UpsertSubscriptionBindingsAsync(string schemaName, string subscriberServiceUri, string endpointName, IReadOnlyList<SubscriptionBinding> bindings, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, Func<MessageRoutingContext>? getRoutingContext = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(subscribers);
        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);
        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) => Task.FromResult(false);
        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public void InvalidateCache()
        {
        }
    }

    private sealed class EmptyDialogPoolStore : IDialogPoolStore
    {
        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) => Task.FromResult<PersistedDialogSlot?>(null);
        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.FromResult(Guid.Empty);
        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlySet<Guid>>(new HashSet<Guid>());
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>(StringComparer.OrdinalIgnoreCase));
    }

    private sealed class ConfigurableDialogPoolStore : IDialogPoolStore
    {
        public HashSet<string> ExistingUris { get; } = new(StringComparer.OrdinalIgnoreCase);
        public int ExistenceProbeCalls { get; private set; }
        public int LastProbedCount { get; private set; }
        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) => Task.FromResult<PersistedDialogSlot?>(null);
        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.FromResult(Guid.Empty);
        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlySet<Guid>>(new HashSet<Guid>());
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default)
        {
            ExistenceProbeCalls++;
            LastProbedCount = serviceUris.Count;
            return Task.FromResult<IReadOnlySet<string>>(serviceUris.Where(ExistingUris.Contains).ToHashSet(StringComparer.OrdinalIgnoreCase));
        }
    }

    private sealed class RecordingTransport : IServiceBrokerTransport
    {
        public List<int> MulticastCalls { get; } = [];
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) => Task.FromResult(Guid.NewGuid());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            MulticastCalls.Add(conversationHandles.Count);
            return Task.CompletedTask;
        }

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class CustomDispatcher(
        Func<IReadOnlyList<PreparedOutgoingEnvelope>, Task> onSendBatch,
        Func<IReadOnlyList<PreparedOutgoingEnvelope>, Task>? onPublishBatch = null) : IRawBrokerTransportDispatcher
    {
        public int MaxBatchPayloadBytes => 1_000_000;
        public Task SendRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default) => onSendBatch(messages);
        public Task PublishRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default) =>
            onPublishBatch is not null ? onPublishBatch(messages) : Task.CompletedTask;
        public Task ScheduleRawAsync(PreparedOutgoingEnvelope message, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class AdvancingTimeProvider : TimeProvider
    {
        private DateTimeOffset _now = new(2026, 12, 29, 12, 0, 0, TimeSpan.Zero);
        public override DateTimeOffset GetUtcNow() => _now;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => _now.Ticks;
        public void Advance(TimeSpan delta) => _now = _now.Add(delta);
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message)> Entries { get; } = new();
        public ILogger CreateLogger(string categoryName) => new RecordingLogger(Entries);
        public void Dispose()
        {
        }

        private sealed class RecordingLogger(ConcurrentQueue<(LogLevel, int, string)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception)));
        }
    }

    private static OutboxMessageRecord CreateOutboxRecord(long seq, OutboxOperationKind kind, string endpoint, DateTime now) =>
        new(
            SequenceNumber: seq,
            MessageId: Guid.CreateVersion7(),
            OutboxId: null,
            InboxMessageId: null,
            InboxEndpointName: null,
            OperationKind: kind,
            EndpointName: endpoint,
            PartitionKey: null,
            PrimaryMessageType: "urn:message:ut:item:v1",
            MessageTypes: ["urn:message:ut:item:v1"],
            EnvelopeJsonUtf8: "{}"u8.ToArray(),
            CreatedAtUtc: new DateTimeOffset(now, TimeSpan.Zero));

    private static OutboxMessage CreatePendingOutbox(OutboxOperationKind kind, string endpoint, DateTime now) => new()
    {
        MessageId = Guid.CreateVersion7(),
        OperationKind = kind,
        EndpointName = endpoint,
        PrimaryMessageType = "urn:message:ut:item:v1",
        MessageTypesJson = "[\"urn:message:ut:item:v1\"]",
        EnvelopeJsonUtf8 = "{}"u8.ToArray(),
        CreatedAtUtc = now,
    };

    private sealed class UnusedSqlConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<Microsoft.Data.SqlClient.SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public string DescribeTarget() => "unused";
    }

    private sealed class UnusedTxFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class SlotAwareMissingDialogPool(string missingServiceUri, int missingSlot) : IDialogPool
    {
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;
        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            if (string.Equals(targetServiceUri, missingServiceUri, StringComparison.OrdinalIgnoreCase) && slotIndex == missingSlot)
            {
                throw new EndpointNotFoundException("missing-ep", targetServiceUri);
            }

            return Task.FromResult(new CachedDialogSlot(Guid.NewGuid(), DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddHours(1), 0));
        }

        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
    }
}
