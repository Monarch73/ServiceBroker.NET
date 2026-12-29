using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 2 selective DLQ peeking, transactional replay/purge with zero-match short-circuit,
/// custom <c>DeadLetterEndpoint</c> routing, and diagnostics surfacing.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SelectiveDlqManagementServiceUnitTests
{
    private const string OrdersEndpoint = "orders";
    private const string BillingEndpoint = "billing";
    private const string SharedErrorsEndpoint = "shared-errors";
    private const string OrderCreatedUrn = "urn:message:orders:created:v1";
    private const string InvoiceIssuedUrn = "urn:message:billing:issued:v1";
    private const string CorruptRawPayload = "{not-valid-json";

    private static readonly DateTimeOffset FixedNow = new(2026, 12, 25, 12, 0, 0, TimeSpan.Zero);

    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task DeadLetterRouter_CustomEndpointOnModel_RoutesToTargetDlqPreservesOriginalAndLogs3003()
    {
        var model = BuildTopology(
            new EndpointTopologyDefinition(OrdersEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
            new EndpointTopologyDefinition(SharedErrorsEndpoint));
        EndpointTopologyModel orders = model.Endpoints.Single(e => e.EndpointName == OrdersEndpoint);
        var dialogPool = new RecordingDialogPool();
        var logger = new RecordingLogger<DeadLetterRouter>();
        var router = new DeadLetterRouter(dialogPool, logger, new FixedTimeProvider(FixedNow));
        var tx = new RecordingTransactionContext();

        Guid msgId = Guid.CreateVersion7();
        MessageEnvelope envelope = CreateEnvelope(msgId, OrderCreatedUrn, OrdersEndpoint);
        var received = CreateReceivedMessage(Guid.CreateVersion7(), 1, model.EnvelopeMessageTypeUri, []);
        var fault = new FaultMetadata("System.InvalidOperationException", "boom", null, 3, 1, "host-a");

        await router.SendToDeadLetterAsync(
            model,
            orders,
            tx,
            received,
            envelope,
            DeadLetterReason.RetryExhausted,
            fault,
            TestContext.CancellationToken);

        Assert.HasCount(1, dialogPool.Sent);
        SentDialogMessage sent = dialogPool.Sent[0];
        Assert.AreEqual(TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, SharedErrorsEndpoint), sent.TargetServiceUri);
        Assert.AreEqual(model.DlqContractUri, sent.ContractUri);
        Assert.AreEqual(model.DlqMessageTypeUri, sent.MessageTypeUri);

        DeadLetterEnvelope dlqEnvelope = DeadLetterRouter.DeserializeDeadLetterEnvelope(sent.Body);
        Assert.AreEqual(OrdersEndpoint, dlqEnvelope.OriginalEndpoint);
        Assert.AreEqual(orders.ServiceUri, dlqEnvelope.OriginalService);
        Assert.AreEqual(msgId, dlqEnvelope.OriginalEnvelope?.MessageId);
        Assert.AreEqual(1, router.DeadLetteredCount);
        Assert.IsTrue(logger.EventIds.Contains(ServiceBrokerLogEventIds.MessageDeadLetteredToCustomEndpoint));
        Assert.IsFalse(logger.EventIds.Contains(ServiceBrokerLogEventIds.MessageDeadLettered));

        // RequeueRawDeadLetterAsync must always target the endpoint's own DLQ service, never follow DeadLetterEndpoint
        await router.RequeueRawDeadLetterAsync(model, orders, tx, sent.Body, TestContext.CancellationToken);
        Assert.HasCount(2, dialogPool.Sent);
        Assert.AreEqual(orders.DeadLetterServiceUri, dialogPool.Sent[1].TargetServiceUri);
    }

    [TestMethod]
    public async Task DeadLetterRouter_CustomEndpointViaResolver_AndDefaultAndSelfLoopGuards()
    {
        var transportOptions = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            Endpoints =
            {
                new EndpointTopologyDefinition(OrdersEndpoint),
                new EndpointTopologyDefinition(BillingEndpoint),
                new EndpointTopologyDefinition(SharedErrorsEndpoint),
            },
        };
        transportOptions.EndpointRoutes[OrdersEndpoint] = new EndpointRoutingOptions
        {
            DeadLetterEndpoint = SharedErrorsEndpoint,
        };

        var resolver = new EndpointRoutingResolver(Options.Create(transportOptions));
        TopologyModel model = TopologyModel.Build(transportOptions.ToTopologyOptions());
        EndpointTopologyModel orders = model.Endpoints.Single(e => e.EndpointName == OrdersEndpoint);
        EndpointTopologyModel billing = model.Endpoints.Single(e => e.EndpointName == BillingEndpoint);
        var dialogPool = new RecordingDialogPool();
        var logger = new RecordingLogger<DeadLetterRouter>();
        var router = new DeadLetterRouter(dialogPool, logger, new FixedTimeProvider(FixedNow), resolver);
        var tx = new RecordingTransactionContext();
        var fault = new FaultMetadata("System.InvalidOperationException", "boom", null, 1, 0, "host-a");
        var received = CreateReceivedMessage(Guid.CreateVersion7(), 1, model.EnvelopeMessageTypeUri, []);

        // Resolver-based redirect for orders (note ToTopologyOptions already merged DeadLetterEndpoint on orders;
        // also construct an EndpointTopologyModel with null DeadLetterEndpoint to verify resolver fallback directly)
        EndpointTopologyModel unmergedOrders = TopologyModel.BuildEndpointModel(model.ServicePrefix, OrdersEndpoint);
        await router.SendToDeadLetterAsync(
            model,
            unmergedOrders,
            tx,
            received,
            CreateEnvelope(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint),
            DeadLetterReason.NonRetryableException,
            fault,
            TestContext.CancellationToken);

        Assert.AreEqual(
            TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, SharedErrorsEndpoint),
            dialogPool.Sent[0].TargetServiceUri);
        Assert.IsTrue(logger.EventIds.Contains(ServiceBrokerLogEventIds.MessageDeadLetteredToCustomEndpoint));

        // Default routing for billing (no custom DeadLetterEndpoint)
        await router.SendToDeadLetterAsync(
            model,
            billing,
            tx,
            received,
            CreateEnvelope(Guid.CreateVersion7(), InvoiceIssuedUrn, BillingEndpoint),
            DeadLetterReason.NonRetryableException,
            fault,
            TestContext.CancellationToken);

        Assert.AreEqual(billing.DeadLetterServiceUri, dialogPool.Sent[1].TargetServiceUri);
        Assert.IsTrue(logger.EventIds.Contains(ServiceBrokerLogEventIds.MessageDeadLettered));

        // Defensive self-loop guard inside DeadLetterRouter
        EndpointTopologyModel selfLoop = orders with { DeadLetterEndpoint = OrdersEndpoint };
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            router.SendToDeadLetterAsync(
                model,
                selfLoop,
                tx,
                received,
                CreateEnvelope(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint),
                DeadLetterReason.NonRetryableException,
                fault,
                TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task PeekDeadLettersAsync_FiltersStreamsAndRespectsByteBudget()
    {
        var model = BuildTopology(new EndpointTopologyDefinition(OrdersEndpoint));
        byte[] match1 = CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.RetryExhausted, FixedNow.AddMinutes(-10));
        byte[] skip1 = CreateDlqBytes(Guid.CreateVersion7(), InvoiceIssuedUrn, BillingEndpoint, DeadLetterReason.NonRetryableException, FixedNow.AddMinutes(-5));
        byte[] match2 = CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.RetryExhausted, FixedNow.AddMinutes(-2));

        var harness = CreateHarness(model, new ManagementOptions
        {
            MaxDeadLetterScanCount = 10,
            MaxDeadLetterScanBytes = match1.LongLength + 1,
        });
        harness.Seed(model.DlqMessageTypeUri, match1, Guid.CreateVersion7(), 1);
        harness.Seed(model.DlqMessageTypeUri, skip1, Guid.CreateVersion7(), 2);
        harness.Seed(model.DlqMessageTypeUri, match2, Guid.CreateVersion7(), 3);

        // Byte budget permits only the first message even when maxCount is larger
        DeadLetterPeekResponse truncated = await harness.Service.PeekDeadLettersAsync(
            OrdersEndpoint,
            maxCount: 10,
            payloadInspectionAuthorized: false,
            query: new DeadLetterPeekQuery(MessageType: OrderCreatedUrn),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(1, truncated.Count);
        Assert.AreEqual(1, truncated.ScannedCount);
        Assert.IsTrue(truncated.HasMore);

        // Relaxed budget scans all 3 and matches 2
        var fullHarness = CreateHarness(model, new ManagementOptions());
        fullHarness.Seed(model.DlqMessageTypeUri, match1, Guid.CreateVersion7(), 1);
        fullHarness.Seed(model.DlqMessageTypeUri, skip1, Guid.CreateVersion7(), 2);
        fullHarness.Seed(model.DlqMessageTypeUri, match2, Guid.CreateVersion7(), 3);

        DeadLetterPeekResponse filtered = await fullHarness.Service.PeekDeadLettersAsync(
            OrdersEndpoint,
            maxCount: 10,
            payloadInspectionAuthorized: false,
            query: new DeadLetterPeekQuery(MessageType: OrderCreatedUrn, Reason: DeadLetterReason.RetryExhausted),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(2, filtered.Count);
        Assert.AreEqual(3, filtered.ScannedCount);
        Assert.IsFalse(filtered.HasMore);
        Assert.AreEqual(0, fullHarness.TxFactory.BeginTransactionCount);
    }

    [TestMethod]
    public async Task ReplayDeadLettersAsync_SelectivePreservesOrderIncrementsReplayCountAndRoutesToOriginalEndpoint()
    {
        var model = BuildTopology(
            new EndpointTopologyDefinition(OrdersEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
            new EndpointTopologyDefinition(BillingEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
            new EndpointTopologyDefinition(SharedErrorsEndpoint));
        var harness = CreateHarness(model);

        Guid orderId1 = Guid.CreateVersion7();
        Guid billingId = Guid.CreateVersion7();
        byte[] orderBytes = CreateDlqBytes(
            orderId1,
            OrderCreatedUrn,
            OrdersEndpoint,
            DeadLetterReason.RetryExhausted,
            FixedNow.AddMinutes(-3),
            extraHeaders: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.FaultExceptionType] = "System.Exception",
                [ServiceBrokerHeaders.FaultMessage] = "bad",
                [ServiceBrokerHeaders.FaultStackTrace] = "trace",
                [ServiceBrokerHeaders.FaultTimestamp] = "2026-01-01T00:00:00Z",
                [ServiceBrokerHeaders.FaultHost] = "host",
                [ServiceBrokerHeaders.RetryCount] = "3",
                [ServiceBrokerHeaders.RedeliveryCount] = "2",
            });
        byte[] billingBytes = CreateDlqBytes(
            billingId,
            InvoiceIssuedUrn,
            BillingEndpoint,
            DeadLetterReason.NonRetryableException,
            FixedNow.AddMinutes(-2));
        byte[] corruptBytes = Encoding.UTF8.GetBytes(CorruptRawPayload);

        harness.Seed(model.DlqMessageTypeUri, corruptBytes, Guid.CreateVersion7(), 1);
        harness.Seed(model.DlqMessageTypeUri, orderBytes, Guid.CreateVersion7(), 2);
        harness.Seed(model.DlqMessageTypeUri, billingBytes, Guid.CreateVersion7(), 3);

        // First replay from shared-errors filtering by MessageType = OrderCreatedUrn
        DeadLetterReplayResponse response = await harness.Service.ReplayDeadLettersAsync(
            SharedErrorsEndpoint,
            new DeadLetterReplayRequest(MaxCount: 10, MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(1, response.ReplayedCount);
        Assert.AreEqual(3, response.ScannedCount);
        Assert.AreEqual(2, response.SkippedCount);
        Assert.AreEqual(1, response.SkippedUnparseableCount);
        Assert.AreEqual(response.ScannedCount, response.ReplayedCount + response.SkippedCount);
        Assert.IsGreaterThanOrEqualTo(response.SkippedUnparseableCount, response.SkippedCount);
        Assert.IsNull(response.TargetEndpoint);
        Assert.AreEqual(orderId1, response.ReplayedMessageIds[0]);

        // Routed back to OriginalEndpoint ("orders")
        Assert.HasCount(1, harness.Dispatcher.Sent);
        Assert.AreEqual(TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, OrdersEndpoint), harness.Dispatcher.Sent[0].TargetServiceUri);
        MessageEnvelope replayed1 = harness.Serializer.DeserializeEnvelope(harness.Dispatcher.Sent[0].Bytes);
        Assert.AreEqual("1", replayed1.Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
        Assert.AreEqual("0", replayed1.Headers[ServiceBrokerHeaders.RedeliveryCount]);
        Assert.AreEqual(OrdersEndpoint, replayed1.Headers[ServiceBrokerHeaders.OriginalEndpoint]);
        Assert.AreEqual(orderId1.ToString("D"), replayed1.Headers[ServiceBrokerHeaders.OriginalMessageId]);
        Assert.AreEqual(FixedNow.ToString("O"), replayed1.Headers[ServiceBrokerHeaders.ReplayedAt]);
        Assert.IsFalse(replayed1.Headers.ContainsKey(ServiceBrokerHeaders.FaultExceptionType));
        Assert.IsFalse(replayed1.Headers.ContainsKey(ServiceBrokerHeaders.FaultMessage));
        Assert.IsFalse(replayed1.Headers.ContainsKey(ServiceBrokerHeaders.FaultStackTrace));
        Assert.IsFalse(replayed1.Headers.ContainsKey(ServiceBrokerHeaders.FaultTimestamp));
        Assert.IsFalse(replayed1.Headers.ContainsKey(ServiceBrokerHeaders.FaultHost));
        Assert.IsFalse(replayed1.Headers.ContainsKey(ServiceBrokerHeaders.RetryCount));

        // Corrupt + billing preserved verbatim in exact FIFO order on shared-errors DLQ
        Assert.HasCount(2, harness.DialogPool.Sent);
        Assert.IsTrue(harness.DialogPool.Sent[0].Body.AsSpan().SequenceEqual(corruptBytes));
        Assert.IsTrue(harness.DialogPool.Sent[1].Body.AsSpan().SequenceEqual(billingBytes));
        string sharedDlqUri = TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, SharedErrorsEndpoint);
        Assert.AreEqual(sharedDlqUri, harness.DialogPool.Sent[0].TargetServiceUri);
        Assert.AreEqual(sharedDlqUri, harness.DialogPool.Sent[1].TargetServiceUri);

        // Second replay increments sb-dlq-replay-count from 1 -> 2 and supports TargetEndpoint override
        var secondHarness = CreateHarness(model);
        byte[] replayedOnceDlq = CreateDlqBytes(
            orderId1,
            OrderCreatedUrn,
            OrdersEndpoint,
            DeadLetterReason.NonRetryableException,
            FixedNow,
            extraHeaders: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.DeadLetterReplayCount] = "1",
            });
        secondHarness.Seed(model.DlqMessageTypeUri, replayedOnceDlq, Guid.CreateVersion7(), 1);

        DeadLetterReplayResponse secondResponse = await secondHarness.Service.ReplayDeadLettersAsync(
            SharedErrorsEndpoint,
            new DeadLetterReplayRequest(TargetEndpoint: BillingEndpoint),
            TestContext.CancellationToken);

        Assert.AreEqual(BillingEndpoint, secondResponse.TargetEndpoint);
        Assert.AreEqual(
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, BillingEndpoint),
            secondHarness.Dispatcher.Sent[0].TargetServiceUri);
        MessageEnvelope replayed2 = secondHarness.Serializer.DeserializeEnvelope(secondHarness.Dispatcher.Sent[0].Bytes);
        Assert.AreEqual("2", replayed2.Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
        Assert.AreEqual(OrdersEndpoint, replayed2.Headers[ServiceBrokerHeaders.OriginalEndpoint]);

        // Clamping at int.MaxValue
        var maxHarness = CreateHarness(model);
        byte[] maxCountDlq = CreateDlqBytes(
            Guid.CreateVersion7(),
            OrderCreatedUrn,
            OrdersEndpoint,
            DeadLetterReason.NonRetryableException,
            FixedNow,
            extraHeaders: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.DeadLetterReplayCount] = int.MaxValue.ToString(System.Globalization.CultureInfo.InvariantCulture),
            });
        maxHarness.Seed(model.DlqMessageTypeUri, maxCountDlq, Guid.CreateVersion7(), 1);
        await maxHarness.Service.ReplayDeadLettersAsync(SharedErrorsEndpoint, new DeadLetterReplayRequest(), TestContext.CancellationToken);
        MessageEnvelope clampedEnvelope = maxHarness.Serializer.DeserializeEnvelope(maxHarness.Dispatcher.Sent[0].Bytes);
        Assert.AreEqual(int.MaxValue.ToString(System.Globalization.CultureInfo.InvariantCulture), clampedEnvelope.Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
    }

    [TestMethod]
    public async Task ReplayDeadLettersAsync_TargetEndpointValidation_ChecksSysServicesAndRejectsMissing()
    {
        var model = BuildTopology(new EndpointTopologyDefinition(OrdersEndpoint));
        var harness = CreateHarness(model);
        harness.DlqStore.ServiceExistsResult = false;
        harness.Seed(
            model.DlqMessageTypeUri,
            CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.NonRetryableException, FixedNow),
            Guid.CreateVersion7(),
            1);

        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(() =>
            harness.Service.ReplayDeadLettersAsync(
                OrdersEndpoint,
                new DeadLetterReplayRequest(TargetEndpoint: "does-not-exist"),
                TestContext.CancellationToken));

        Assert.AreEqual(1, harness.DlqStore.ServiceExistsCalls);
        Assert.AreEqual(0, harness.TxFactory.BeginTransactionCount);

        // When sys.services reports the service exists (e.g., provisioned by another replica), replay succeeds
        harness.DlqStore.ServiceExistsResult = true;
        DeadLetterReplayResponse ok = await harness.Service.ReplayDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterReplayRequest(TargetEndpoint: "remote-ep"),
            TestContext.CancellationToken);

        Assert.AreEqual(1, ok.ReplayedCount);
        Assert.AreEqual("remote-ep", ok.TargetEndpoint);
        Assert.AreEqual(
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, "remote-ep"),
            harness.Dispatcher.Sent[0].TargetServiceUri);
    }

    [TestMethod]
    public async Task ReplayDeadLettersAsync_MixedHealthyMissingAndAllMissingAndZeroMatch_SinglePreflightAndSkipsMissing()
    {
        var model = BuildTopology(
            new EndpointTopologyDefinition(OrdersEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
            new EndpointTopologyDefinition(BillingEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
            new EndpointTopologyDefinition(SharedErrorsEndpoint));

        string ordersUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, OrdersEndpoint);
        string billingUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, BillingEndpoint);
        byte[] ordersBytes = CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.RetryExhausted, FixedNow);
        byte[] billingBytes = CreateDlqBytes(Guid.CreateVersion7(), InvoiceIssuedUrn, BillingEndpoint, DeadLetterReason.RetryExhausted, FixedNow);

        // 1. Mixed healthy (billing) + missing (orders): single preflight PeekAsync, replays billing, skips orders.
        var mixedHarness = CreateHarness(model);
        mixedHarness.DlqStore.ExistingServiceUris = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { billingUri };
        mixedHarness.Seed(model.DlqMessageTypeUri, ordersBytes, Guid.CreateVersion7(), 1);
        mixedHarness.Seed(model.DlqMessageTypeUri, billingBytes, Guid.CreateVersion7(), 2);

        DeadLetterReplayResponse mixedResp = await mixedHarness.Service.ReplayDeadLettersAsync(
            SharedErrorsEndpoint,
            new DeadLetterReplayRequest(MaxCount: 10),
            TestContext.CancellationToken);

        Assert.AreEqual(1, mixedHarness.DlqStore.PeekCalls);
        Assert.AreEqual(1, mixedResp.ReplayedCount);
        Assert.AreEqual(1, mixedResp.SkippedMissingTargetCount);
        Assert.IsNotNull(mixedResp.MissingTargetEndpoints);
        Assert.HasCount(1, mixedResp.MissingTargetEndpoints);
        Assert.AreEqual(OrdersEndpoint, mixedResp.MissingTargetEndpoints[0]);
        Assert.AreEqual(1, mixedHarness.TxFactory.CommittedCount);
        Assert.AreEqual(0, mixedHarness.TxFactory.RolledBackCount);
        Assert.HasCount(1, mixedHarness.DialogPool.Sent);
        Assert.IsTrue(mixedHarness.DialogPool.Sent[0].Body.AsSpan().SequenceEqual(ordersBytes));

        // 2. All matching entries target missing endpoint: throws EndpointNotFoundException BEFORE RECEIVE.
        var allMissingHarness = CreateHarness(model);
        allMissingHarness.DlqStore.ExistingServiceUris = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        allMissingHarness.Seed(model.DlqMessageTypeUri, ordersBytes, Guid.CreateVersion7(), 1);

        EndpointNotFoundException missingEx = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(() =>
            allMissingHarness.Service.ReplayDeadLettersAsync(
                SharedErrorsEndpoint,
                new DeadLetterReplayRequest(MaxCount: 10),
                TestContext.CancellationToken));

        Assert.AreEqual(OrdersEndpoint, missingEx.EndpointName);
        Assert.AreEqual(ordersUri, missingEx.TargetServiceUri);
        Assert.AreEqual(1, allMissingHarness.DlqStore.PeekCalls);
        Assert.AreEqual(0, allMissingHarness.TxFactory.BeginTransactionCount);

        // 3. Zero matching entries: 0 ServiceExistsAsync calls, 0 BeginTransactionAsync calls.
        var zeroMatchHarness = CreateHarness(model);
        zeroMatchHarness.Seed(model.DlqMessageTypeUri, billingBytes, Guid.CreateVersion7(), 1);

        DeadLetterReplayResponse zeroResp = await zeroMatchHarness.Service.ReplayDeadLettersAsync(
            SharedErrorsEndpoint,
            new DeadLetterReplayRequest(MaxCount: 10, MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(0, zeroResp.ReplayedCount);
        Assert.AreEqual(0, zeroResp.SkippedMissingTargetCount);
        Assert.AreEqual(1, zeroMatchHarness.DlqStore.PeekCalls);
        Assert.AreEqual(0, zeroMatchHarness.DlqStore.ServiceExistsCalls);
        Assert.AreEqual(0, zeroMatchHarness.TxFactory.BeginTransactionCount);
    }

    [TestMethod]
    public async Task ReplayDeadLettersAsync_ExplicitTargetInTopologyMissingInSql_ThrowsEndpointNotFoundBeforeReceive()
    {
        var model = BuildTopology(
            new EndpointTopologyDefinition(OrdersEndpoint),
            new EndpointTopologyDefinition(BillingEndpoint));
        var harness = CreateHarness(model);
        harness.DlqStore.ServiceExistsResult = false;
        harness.Seed(
            model.DlqMessageTypeUri,
            CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.NonRetryableException, FixedNow),
            Guid.CreateVersion7(),
            1);

        EndpointNotFoundException ex = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(() =>
            harness.Service.ReplayDeadLettersAsync(
                OrdersEndpoint,
                new DeadLetterReplayRequest(TargetEndpoint: BillingEndpoint),
                TestContext.CancellationToken));

        Assert.AreEqual(BillingEndpoint, ex.EndpointName);
        Assert.AreEqual(1, harness.DlqStore.ServiceExistsCalls);
        Assert.AreEqual(0, harness.TxFactory.BeginTransactionCount);
    }

    [TestMethod]
    public async Task ReplayDeadLettersAsync_ToctouEndpointNotFoundDuringDispatch_RollsBackSavepointRequeuesAllFifoAndCommits()
    {
        var model = BuildTopology(
            new EndpointTopologyDefinition(OrdersEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
            new EndpointTopologyDefinition(BillingEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
            new EndpointTopologyDefinition(SharedErrorsEndpoint));
        var harness = CreateHarness(model);
        string ordersUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, OrdersEndpoint);

        byte[] firstBytes = CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.RetryExhausted, FixedNow);
        byte[] secondBytes = CreateDlqBytes(Guid.CreateVersion7(), InvoiceIssuedUrn, BillingEndpoint, DeadLetterReason.RetryExhausted, FixedNow);
        harness.Seed(model.DlqMessageTypeUri, firstBytes, Guid.CreateVersion7(), 1);
        harness.Seed(model.DlqMessageTypeUri, secondBytes, Guid.CreateVersion7(), 2);
        harness.Dispatcher.ThrowOnNextSend = new EndpointNotFoundException(OrdersEndpoint, ordersUri);

        await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(() =>
            harness.Service.ReplayDeadLettersAsync(
                SharedErrorsEndpoint,
                new DeadLetterReplayRequest(MaxCount: 10),
                TestContext.CancellationToken));

        Assert.Contains("sb_dlq_replay", harness.TxFactory.SavedSavepoints);
        Assert.Contains("sb_dlq_replay", harness.TxFactory.RolledBackSavepoints);
        Assert.AreEqual(1, harness.TxFactory.CommittedCount);
        Assert.AreEqual(0, harness.TxFactory.RolledBackCount);
        Assert.HasCount(2, harness.DialogPool.Sent);
        Assert.IsTrue(harness.DialogPool.Sent[0].Body.AsSpan().SequenceEqual(firstBytes));
        Assert.IsTrue(harness.DialogPool.Sent[1].Body.AsSpan().SequenceEqual(secondBytes));
    }

    [TestMethod]
    public async Task PurgeDeadLettersAsync_SelectiveByIdsTypeReasonAndQueueEntryKeys_PreservesRemainingFifo()
    {
        var model = BuildTopology(new EndpointTopologyDefinition(OrdersEndpoint));

        // 1. Combined MessageIds + QueueEntryKeys purges both valid target and corrupt row, preserving others FIFO
        var harness = CreateHarness(model);
        Guid keepId1 = Guid.CreateVersion7();
        Guid purgeId = Guid.CreateVersion7();
        Guid keepId2 = Guid.CreateVersion7();
        Guid corruptHandle = Guid.CreateVersion7();

        byte[] keep1Bytes = CreateDlqBytes(keepId1, InvoiceIssuedUrn, OrdersEndpoint, DeadLetterReason.NonRetryableException, FixedNow);
        byte[] purgeBytes = CreateDlqBytes(purgeId, OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.RetryExhausted, FixedNow);
        byte[] corruptBytes = Encoding.UTF8.GetBytes(CorruptRawPayload);
        byte[] keep2Bytes = CreateDlqBytes(keepId2, OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.MessageExpired, FixedNow);

        harness.Seed(model.DlqMessageTypeUri, keep1Bytes, Guid.CreateVersion7(), 10);
        harness.Seed(model.DlqMessageTypeUri, purgeBytes, Guid.CreateVersion7(), 11);
        harness.Seed(model.DlqMessageTypeUri, corruptBytes, corruptHandle, 12);
        harness.Seed(model.DlqMessageTypeUri, keep2Bytes, Guid.CreateVersion7(), 13);

        DeadLetterPurgeResponse combined = await harness.Service.PurgeDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterPurgeRequest(
                Confirm: true,
                MaxCount: 10,
                MessageIds: [purgeId],
                QueueEntryKeys: [new DeadLetterQueueEntryKey(corruptHandle, 12)]),
            TestContext.CancellationToken);

        Assert.AreEqual(2, combined.PurgedCount);
        Assert.AreEqual(4, combined.ScannedCount);
        Assert.AreEqual(2, combined.SkippedCount);
        Assert.HasCount(2, harness.DialogPool.Sent);
        Assert.IsTrue(harness.DialogPool.Sent[0].Body.AsSpan().SequenceEqual(keep1Bytes));
        Assert.IsTrue(harness.DialogPool.Sent[1].Body.AsSpan().SequenceEqual(keep2Bytes));

        // 2. Purge solely by Reason = DeserializationFailed removes corrupt row
        var reasonHarness = CreateHarness(model);
        reasonHarness.Seed(model.DlqMessageTypeUri, keep1Bytes, Guid.CreateVersion7(), 1);
        reasonHarness.Seed(model.DlqMessageTypeUri, corruptBytes, Guid.CreateVersion7(), 2);

        DeadLetterPurgeResponse byReason = await reasonHarness.Service.PurgeDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterPurgeRequest(Confirm: true, Reason: DeadLetterReason.DeserializationFailed),
            TestContext.CancellationToken);

        Assert.AreEqual(1, byReason.PurgedCount);
        Assert.AreEqual(2, byReason.ScannedCount);
        Assert.AreEqual(1, byReason.SkippedCount);
        Assert.HasCount(1, reasonHarness.DialogPool.Sent);
        Assert.IsTrue(reasonHarness.DialogPool.Sent[0].Body.AsSpan().SequenceEqual(keep1Bytes));

        // 3. Purge solely by QueueEntryKeys stops early once all unique keys are found and preserves leftover batch items
        var keyHarness = CreateHarness(model);
        Guid targetKeyHandle = Guid.CreateVersion7();
        keyHarness.Seed(model.DlqMessageTypeUri, corruptBytes, targetKeyHandle, 5);
        keyHarness.Seed(model.DlqMessageTypeUri, keep1Bytes, Guid.CreateVersion7(), 6);

        DeadLetterPurgeResponse byKey = await keyHarness.Service.PurgeDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterPurgeRequest(
                Confirm: true,
                QueueEntryKeys: [new DeadLetterQueueEntryKey(targetKeyHandle, 5)]),
            TestContext.CancellationToken);

        Assert.AreEqual(1, byKey.PurgedCount);
        Assert.AreEqual(1, byKey.ScannedCount);
        Assert.AreEqual(0, byKey.SkippedCount);
        Assert.HasCount(1, keyHarness.DialogPool.Sent);
        Assert.IsTrue(keyHarness.DialogPool.Sent[0].Body.AsSpan().SequenceEqual(keep1Bytes));

        // 4. Unfiltered fast path reports ScannedCount = PurgedCount, SkippedCount = 0
        var fastHarness = CreateHarness(model);
        fastHarness.Seed(model.DlqMessageTypeUri, keep1Bytes, Guid.CreateVersion7(), 1);
        fastHarness.Seed(model.DlqMessageTypeUri, keep2Bytes, Guid.CreateVersion7(), 2);
        DeadLetterPurgeResponse fast = await fastHarness.Service.PurgeDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterPurgeRequest(Confirm: true, MaxCount: 10),
            TestContext.CancellationToken);
        Assert.AreEqual(2, fast.PurgedCount);
        Assert.AreEqual(2, fast.ScannedCount);
        Assert.AreEqual(0, fast.SkippedCount);
    }

    [TestMethod]
    public async Task ZeroMatchShortCircuit_AvoidsReceiveTxAndConcurrentRaceRollsBack()
    {
        var model = BuildTopology(new EndpointTopologyDefinition(OrdersEndpoint));
        byte[] corruptBytes = Encoding.UTF8.GetBytes(CorruptRawPayload);
        byte[] billingBytes = CreateDlqBytes(Guid.CreateVersion7(), InvoiceIssuedUrn, BillingEndpoint, DeadLetterReason.NonRetryableException, FixedNow);

        // Pre-flight zero-match on Replay with all-corrupt DLQ -> zero BeginTransactionAsync/ReceiveBatchAsync
        var corruptHarness = CreateHarness(model);
        corruptHarness.Seed(model.DlqMessageTypeUri, corruptBytes, Guid.CreateVersion7(), 1);
        corruptHarness.Seed(model.DlqMessageTypeUri, billingBytes, Guid.CreateVersion7(), 2);

        DeadLetterReplayResponse replayZero = await corruptHarness.Service.ReplayDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterReplayRequest(MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(0, replayZero.ReplayedCount);
        Assert.AreEqual(2, replayZero.ScannedCount);
        Assert.AreEqual(2, replayZero.SkippedCount);
        Assert.AreEqual(1, replayZero.SkippedUnparseableCount);
        Assert.AreEqual(0, corruptHarness.TxFactory.BeginTransactionCount);
        Assert.AreEqual(0, corruptHarness.Transport.ReceiveCalls);

        // Pre-flight zero-match on filtered Purge -> zero BeginTransactionAsync/ReceiveBatchAsync
        DeadLetterPurgeResponse purgeZero = await corruptHarness.Service.PurgeDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterPurgeRequest(Confirm: true, MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(0, purgeZero.PurgedCount);
        Assert.AreEqual(2, purgeZero.ScannedCount);
        Assert.AreEqual(2, purgeZero.SkippedCount);
        Assert.AreEqual(0, corruptHarness.TxFactory.BeginTransactionCount);
        Assert.AreEqual(0, corruptHarness.Transport.ReceiveCalls);

        // Concurrent race: pre-flight sees matching row, but queue returns only non-matching row on RECEIVE -> RollbackAsync!
        var raceHarness = CreateHarness(model);
        byte[] matchingBytes = CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.NonRetryableException, FixedNow);
        raceHarness.DlqStore.Seed(new DeadLetterQueueEntry(Guid.CreateVersion7(), 1, model.DlqMessageTypeUri, matchingBytes));
        raceHarness.Transport.EnqueueBatch([CreateReceivedMessage(Guid.CreateVersion7(), 2, model.DlqMessageTypeUri, billingBytes)]);

        DeadLetterReplayResponse raceReplay = await raceHarness.Service.ReplayDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterReplayRequest(MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(0, raceReplay.ReplayedCount);
        Assert.AreEqual(1, raceReplay.ScannedCount);
        Assert.AreEqual(1, raceReplay.SkippedCount);
        Assert.AreEqual(0, raceHarness.TxFactory.CommittedCount);
        Assert.AreEqual(1, raceHarness.TxFactory.RolledBackCount);

        var purgeRaceHarness = CreateHarness(model);
        purgeRaceHarness.DlqStore.Seed(new DeadLetterQueueEntry(Guid.CreateVersion7(), 1, model.DlqMessageTypeUri, matchingBytes));
        purgeRaceHarness.Transport.EnqueueBatch([CreateReceivedMessage(Guid.CreateVersion7(), 2, model.DlqMessageTypeUri, billingBytes)]);

        DeadLetterPurgeResponse racePurge = await purgeRaceHarness.Service.PurgeDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterPurgeRequest(Confirm: true, MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(0, racePurge.PurgedCount);
        Assert.AreEqual(1, racePurge.ScannedCount);
        Assert.AreEqual(1, racePurge.SkippedCount);
        Assert.AreEqual(0, purgeRaceHarness.TxFactory.CommittedCount);
        Assert.AreEqual(1, purgeRaceHarness.TxFactory.RolledBackCount);
    }

    [TestMethod]
    public async Task ReceiveLoop_DrainsMultiplePartialConversationGroupBatchesBeforeEmpty()
    {
        var model = BuildTopology(new EndpointTopologyDefinition(OrdersEndpoint));
        byte[] msg1 = CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.NonRetryableException, FixedNow);
        byte[] msg2 = CreateDlqBytes(Guid.CreateVersion7(), OrderCreatedUrn, OrdersEndpoint, DeadLetterReason.NonRetryableException, FixedNow);

        // Replay across two partial batches (< 64) before empty batch []
        var replayHarness = CreateHarness(model);
        replayHarness.DlqStore.Seed(new DeadLetterQueueEntry(Guid.CreateVersion7(), 1, model.DlqMessageTypeUri, msg1));
        replayHarness.DlqStore.Seed(new DeadLetterQueueEntry(Guid.CreateVersion7(), 2, model.DlqMessageTypeUri, msg2));
        replayHarness.Transport.EnqueueBatch([CreateReceivedMessage(Guid.CreateVersion7(), 1, model.DlqMessageTypeUri, msg1)]);
        replayHarness.Transport.EnqueueBatch([CreateReceivedMessage(Guid.CreateVersion7(), 2, model.DlqMessageTypeUri, msg2)]);

        DeadLetterReplayResponse replayed = await replayHarness.Service.ReplayDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterReplayRequest(MaxCount: 10, MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(2, replayed.ReplayedCount);
        Assert.AreEqual(3, replayHarness.Transport.ReceiveCalls);
        Assert.IsTrue(replayHarness.Transport.RequestedBatchSizes.All(static s => s == 64));

        // Purge across two partial batches (< 64) before empty batch []
        var purgeHarness = CreateHarness(model);
        purgeHarness.DlqStore.Seed(new DeadLetterQueueEntry(Guid.CreateVersion7(), 1, model.DlqMessageTypeUri, msg1));
        purgeHarness.DlqStore.Seed(new DeadLetterQueueEntry(Guid.CreateVersion7(), 2, model.DlqMessageTypeUri, msg2));
        purgeHarness.Transport.EnqueueBatch([CreateReceivedMessage(Guid.CreateVersion7(), 1, model.DlqMessageTypeUri, msg1)]);
        purgeHarness.Transport.EnqueueBatch([CreateReceivedMessage(Guid.CreateVersion7(), 2, model.DlqMessageTypeUri, msg2)]);

        DeadLetterPurgeResponse purged = await purgeHarness.Service.PurgeDeadLettersAsync(
            OrdersEndpoint,
            new DeadLetterPurgeRequest(Confirm: true, MaxCount: 10, MessageType: OrderCreatedUrn),
            TestContext.CancellationToken);

        Assert.AreEqual(2, purged.PurgedCount);
        Assert.AreEqual(3, purgeHarness.Transport.ReceiveCalls);
        Assert.IsTrue(purgeHarness.Transport.RequestedBatchSizes.All(static s => s == 64));
    }

    [TestMethod]
    public async Task PipelineDiagnosticsService_SurfacesDeadLetterEndpointForConfiguredAndDiscoveredEndpoints()
    {
        var transportOptions = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            Endpoints =
            {
                new EndpointTopologyDefinition(OrdersEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint),
                new EndpointTopologyDefinition(SharedErrorsEndpoint),
            },
        };
        transportOptions.EndpointRoutes["dynamic-orders"] = new EndpointRoutingOptions
        {
            DeadLetterEndpoint = SharedErrorsEndpoint,
        };

        TopologyModel model = TopologyModel.Build(transportOptions.ToTopologyOptions());
        var resolver = new EndpointRoutingResolver(Options.Create(transportOptions));
        var catalogSnapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool, long)>(StringComparer.OrdinalIgnoreCase)
            {
                ["q_orders"] = (true, 1),
                ["q_shared_errors"] = (true, 0),
                ["q_dynamic_orders"] = (true, 2),
            },
            QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["q_dynamic_orders"] = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, "dynamic-orders"),
            },
            ConversationStates: [],
            TransmissionErrors: []);

        var service = new PipelineDiagnosticsService(
            new StubTopologyStateProvider(model),
            new StubCatalogStore(catalogSnapshot),
            new StubScheduledMessageStore(),
            new StubSubscriptionRegistry(),
            new StubReceiveDiagnostics(),
            Options.Create(new ManagementOptions()),
            new FixedTimeProvider(FixedNow),
            resolver);

        PipelineOverviewDto overview = await service.GetOverviewAsync(TestContext.CancellationToken);

        EndpointDiagnosticsDto ordersDto = overview.Endpoints.Single(e => e.EndpointName == OrdersEndpoint);
        EndpointDiagnosticsDto sharedDto = overview.Endpoints.Single(e => e.EndpointName == SharedErrorsEndpoint);
        EndpointDiagnosticsDto dynamicDto = overview.Endpoints.Single(e => e.EndpointName == "dynamic-orders");

        Assert.AreEqual(SharedErrorsEndpoint, ordersDto.DeadLetterEndpoint);
        Assert.IsNull(sharedDto.DeadLetterEndpoint);
        Assert.AreEqual(SharedErrorsEndpoint, dynamicDto.DeadLetterEndpoint);
    }

    private static ReceivedBrokerMessage CreateReceivedMessage(
        Guid handle,
        long sequenceNumber,
        string messageTypeUri,
        byte[] body) =>
        new(
            ConversationGroupId: handle,
            ConversationHandle: handle,
            MessageSequenceNumber: sequenceNumber,
            MessageTypeName: messageTypeUri,
            MessageBody: body,
            ServiceName: "//servicebroker.net/services/orders/dlq",
            ContractName: "//servicebroker.net/v1/contracts/dlq",
            QueuingOrder: sequenceNumber);

    private static TopologyModel BuildTopology(params EndpointTopologyDefinition[] endpoints)
    {
        var opts = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
        };
        foreach (EndpointTopologyDefinition ep in endpoints)
        {
            opts.Endpoints.Add(ep);
        }

        return TopologyModel.Build(opts.ToTopologyOptions());
    }

    private static TestHarness CreateHarness(TopologyModel model, ManagementOptions? managementOptions = null)
    {
        var txFactory = new RecordingTransactionFactory();
        var dlqStore = new FakeDlqStore();
        var transport = new BatchedQueueTransport();
        var dialogPool = new RecordingDialogPool();
        var dispatcher = new RecordingDispatcher();
        var serializer = new SystemTextJsonMessageSerializer();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        var router = new DeadLetterRouter(dialogPool, timeProvider: new FixedTimeProvider(FixedNow));
        var service = new DeadLetterManagementService(
            new StubTopologyStateProvider(model),
            dispatcher,
            txFactory,
            dlqStore,
            transport,
            systemHandler,
            router,
            serializer,
            Options.Create(managementOptions ?? new ManagementOptions()),
            new FixedTimeProvider(FixedNow));

        return new TestHarness(service, dlqStore, transport, dialogPool, dispatcher, txFactory, serializer);
    }

    private static MessageEnvelope CreateEnvelope(
        Guid messageId,
        string messageType,
        string endpointName,
        IDictionary<string, string>? extraHeaders = null)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (extraHeaders is not null)
        {
            foreach (KeyValuePair<string, string> kvp in extraHeaders)
            {
                headers[kvp.Key] = kvp.Value;
            }
        }

        return new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = messageId,
            MessageType = messageType,
            MessageTypes = [messageType],
            SentAt = FixedNow,
            SourceService = "//servicebroker.net/services/broker/bus",
            DestinationService = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", endpointName),
            ContentType = "application/json",
            Headers = headers,
            Payload = JsonSerializer.SerializeToElement(new { id = messageId }),
        };
    }

    private static byte[] CreateDlqBytes(
        Guid messageId,
        string messageType,
        string originalEndpoint,
        DeadLetterReason reason,
        DateTimeOffset deadLetteredAt,
        IDictionary<string, string>? extraHeaders = null)
    {
        var dlq = new DeadLetterEnvelope(
            DlqVersion: DeadLetterEnvelope.CurrentVersion,
            DeadLetteredAt: deadLetteredAt,
            Reason: reason,
            OriginalEndpoint: originalEndpoint,
            OriginalService: TopologyModel.FormatEndpointServiceUri("//servicebroker.net", originalEndpoint),
            OriginalConversationHandle: Guid.CreateVersion7(),
            OriginalMessageSequenceNumber: 1,
            Fault: new FaultMetadata("System.InvalidOperationException", "fault", null, 3, 1, "host"),
            OriginalEnvelope: CreateEnvelope(messageId, messageType, originalEndpoint, extraHeaders),
            RawBodyBase64: null);

        return JsonSerializer.SerializeToUtf8Bytes(dlq, DlqJsonOptions);
    }

    private sealed record TestHarness(
        DeadLetterManagementService Service,
        FakeDlqStore DlqStore,
        BatchedQueueTransport Transport,
        RecordingDialogPool DialogPool,
        RecordingDispatcher Dispatcher,
        RecordingTransactionFactory TxFactory,
        SystemTextJsonMessageSerializer Serializer)
    {
        public void Seed(string messageTypeUri, byte[] body, Guid handle, long sequenceNumber)
        {
            DlqStore.Seed(new DeadLetterQueueEntry(handle, sequenceNumber, messageTypeUri, body));
            Transport.EnqueueSingle(CreateReceivedMessage(handle, sequenceNumber, messageTypeUri, body));
        }
    }

    private sealed record SentDialogMessage(string TargetServiceUri, string? ContractUri, string MessageTypeUri, byte[] Body);

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public List<int> EventIds { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            EventIds.Add(eventId.Id);
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class StubTopologyStateProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "test-instance";

        public ITopologyModel CurrentModel => model;

        public bool IsInitialized => true;

        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class FakeDlqStore : IDeadLetterQueueStore
    {
        private readonly List<DeadLetterQueueEntry> _entries = [];

        public bool ServiceExistsResult { get; set; } = true;

        public HashSet<string>? ExistingServiceUris { get; set; }

        public int PeekCalls { get; private set; }

        public int ServiceExistsCalls { get; private set; }

        public void Seed(DeadLetterQueueEntry entry) => _entries.Add(entry);

        public Task<DeadLetterPeekBatch> PeekAsync(
            string schemaName,
            string deadLetterQueueName,
            string deadLetterMessageTypeUri,
            int maxMatches,
            int maxScanCount,
            long maxScanBytes,
            Func<DeadLetterQueueEntry, bool>? predicate = null,
            CancellationToken cancellationToken = default)
        {
            PeekCalls++;
            var matched = new List<DeadLetterQueueEntry>();
            int scanned = 0;
            long scannedBytes = 0;
            bool hasMore = false;

            foreach (DeadLetterQueueEntry entry in _entries)
            {
                if (!string.Equals(entry.MessageTypeName, deadLetterMessageTypeUri, StringComparison.Ordinal))
                {
                    continue;
                }

                if (matched.Count >= maxMatches || scanned >= maxScanCount)
                {
                    hasMore = true;
                    break;
                }

                long bodyBytes = entry.MessageBody.LongLength;
                if (scanned > 0 && (bodyBytes > maxScanBytes || scannedBytes > maxScanBytes - bodyBytes))
                {
                    hasMore = true;
                    break;
                }

                scanned++;
                scannedBytes += bodyBytes;
                if (predicate is null || predicate(entry))
                {
                    matched.Add(entry);
                }
            }

            return Task.FromResult(new DeadLetterPeekBatch(matched, scanned, hasMore));
        }

        public Task<bool> ServiceExistsAsync(
            IBrokerTransactionContext transaction,
            string serviceUri,
            CancellationToken cancellationToken = default)
        {
            ServiceExistsCalls++;
            bool exists = ExistingServiceUris is not null
                ? ExistingServiceUris.Contains(serviceUri)
                : ServiceExistsResult;
            return Task.FromResult(exists);
        }
    }

    private sealed class BatchedQueueTransport : IServiceBrokerTransport
    {
        private readonly Queue<IReadOnlyList<ReceivedBrokerMessage>> _batches = new();
        private readonly List<ReceivedBrokerMessage> _singleQueue = [];

        public int ReceiveCalls { get; private set; }

        public List<int> RequestedBatchSizes { get; } = [];

        public void EnqueueSingle(ReceivedBrokerMessage message) => _singleQueue.Add(message);

        public void EnqueueBatch(IReadOnlyList<ReceivedBrokerMessage> batch) => _batches.Enqueue(batch);

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string queueName,
            int batchSize,
            int waitTimeoutMs,
            CancellationToken cancellationToken = default)
        {
            ReceiveCalls++;
            RequestedBatchSizes.Add(batchSize);

            if (_batches.Count > 0)
            {
                return Task.FromResult(_batches.Dequeue());
            }

            if (_singleQueue.Count > 0)
            {
                int take = Math.Min(batchSize, _singleQueue.Count);
                List<ReceivedBrokerMessage> result = _singleQueue.GetRange(0, take);
                _singleQueue.RemoveRange(0, take);
                return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>(result);
            }

            return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        }

        public Task<Guid> BeginDialogAsync(
            IBrokerTransactionContext transaction,
            string fromServiceUri,
            string toServiceUri,
            string contractUri,
            bool enableEncryption = false,
            int? lifetimeSeconds = null,
            string? brokerInstanceSpecifier = null,
            Guid? relatedConversationGroupId = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class RecordingDialogPool : IDialogPool
    {
        public List<SentDialogMessage> Sent { get; } = [];

        public long RotationCount => 0;

        public long NewBrokerRecoveryCount => 0;

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;

        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendWithRecoveryAsync(
            ITopologyModel model,
            IBrokerTransactionContext transaction,
            string targetServiceUri,
            int slotIndex,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            string? contractUri = null,
            CancellationToken cancellationToken = default)
        {
            Sent.Add(new SentDialogMessage(targetServiceUri, contractUri, messageTypeUri, messageBody.ToArray()));
            return Task.CompletedTask;
        }

        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class RecordingDispatcher : IBrokerMessageDispatcher
    {
        public List<(string TargetServiceUri, byte[] Bytes)> Sent { get; } = [];

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Exception? ThrowOnNextSend { get; set; }

        public Task SendOnTransactionAsync(
            IBrokerTransactionContext transaction,
            string targetServiceUri,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            CancellationToken cancellationToken = default)
        {
            if (ThrowOnNextSend is { } toThrow)
            {
                ThrowOnNextSend = null;
                throw toThrow;
            }

            Sent.Add((targetServiceUri, envelopeUtf8Bytes.ToArray()));
            return Task.CompletedTask;
        }

        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class RecordingTransactionFactory : IBrokerTransactionFactory
    {
        public int BeginTransactionCount { get; private set; }

        public int CommittedCount { get; set; }

        public int RolledBackCount { get; set; }

        public List<string> SavedSavepoints { get; } = [];

        public List<string> RolledBackSavepoints { get; } = [];

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default)
        {
            BeginTransactionCount++;
            return ValueTask.FromResult<IBrokerTransactionContext>(new RecordingTransactionContext(this));
        }

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new RecordingTransactionContext());

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            action(new RecordingTransactionContext(), cancellationToken);

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            action(new RecordingTransactionContext(), cancellationToken);
    }

    private sealed class RecordingTransactionContext(RecordingTransactionFactory? owner = null) : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            if (owner is not null)
            {
                owner.CommittedCount++;
            }

            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            if (owner is not null)
            {
                owner.RolledBackCount++;
            }

            return Task.CompletedTask;
        }

        public Task SafeRollbackAsync() => RollbackAsync();

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            owner?.SavedSavepoints.Add(savepointName);
            return Task.CompletedTask;
        }

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            owner?.RolledBackSavepoints.Add(savepointName);
            return Task.FromResult(true);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubCatalogStore(BrokerDiagnosticsCatalogSnapshot snapshot) : IBrokerCatalogStore
    {
        public string TargetDescription => "localhost/sb_ut";

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(string schemaName, int maxTransmissionQueueErrors, CancellationToken cancellationToken = default) =>
            Task.FromResult(snapshot);

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(string schemaName, bool checkTransmissionQueue, bool checkDeadLetterDepth, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class StubScheduledMessageStore : IScheduledMessageStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, Guid conversationHandle, ScheduledMessageOperationKind operationKind, string? targetEndpoint, string? partitionKey, IReadOnlyList<string>? messageTypes, ReadOnlyMemory<byte> envelopeJsonUtf8, DateTime scheduledEnqueueTimeUtc, DateTime createdAtUtc, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, bool deleteOnCompletion, DateTime dispatchedAtUtc, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<Guid?> CancelAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, bool deleteOnCompletion, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(0L);
        public Task MarkFailedAsync(IBrokerTransactionContext transaction, string schemaName, ScheduledMessageEntry entry, DateTime failedAtUtc, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ScheduledMessageRecord>> ListFailedAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);
        public Task<long> CountFailedAsync(string schemaName, CancellationToken cancellationToken = default) => Task.FromResult(0L);
        public Task<bool> DeleteFailedAsync(string schemaName, Guid tokenId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class StubSubscriptionRegistry : ISubscriptionRegistry
    {
        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }

        public Task UpsertSubscriptionBindingsAsync(string schemaName, string subscriberServiceUri, string endpointName, IReadOnlyList<SubscriptionBinding> bindings, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, Func<MessageRoutingContext> getRoutingContext, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public void InvalidateCache()
        {
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);

        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
    }

    private sealed class StubReceiveDiagnostics : IReceiveEndpointDiagnostics
    {
        public long ActiveStreamCount => 0;

        public long ActiveSqlWorkerCount => 0;

        public long LeaseExtensionCount => 0;

        public long LeaseExpirationCount => 0;

        public long QuarantinedPoisonCount => 0;

        public long QueueDisabledDetectionCount => 0;

        public long TotalSqlReceiveRoundTrips => 0;

        public long GetReceiveBatchCount(string endpointName) => 0;

        public bool IsQueueDisabled(string endpointName) => false;

        public IReadOnlyList<string> GetDisabledEndpoints() => [];

        public IReadOnlyList<ConnectedClientStreamDto> GetConnectedClients() => [];
    }
}
