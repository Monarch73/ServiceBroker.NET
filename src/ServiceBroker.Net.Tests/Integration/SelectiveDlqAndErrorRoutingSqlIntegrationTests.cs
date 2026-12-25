using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Feature #08 Wave 5 real SQL Server Testcontainers integration tests covering selective DLQ peek/replay/purge,
/// repeated replay header increments, <c>TargetEndpoint</c> override and validation, corrupt entry targeting via
/// <see cref="DeadLetterQueueEntryKey"/>, zero-match poison-handling safety, and custom <c>DeadLetterEndpoint</c>
/// routing across <see cref="ProvisioningMode.AutoCreate"/>, <see cref="ProvisioningMode.ValidateOnly"/>, and
/// <see cref="TopologyScriptGenerator"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed partial class SelectiveDlqAndErrorRoutingSqlIntegrationTests
{
    private const string TypeAUrn = "urn:message:f08:type-a:v1";
    private const string TypeBUrn = "urn:message:f08:type-b:v1";

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task MixedDlqSelectivePeekAndReplayPreservesRemainingEntriesInFifoOrder()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            testDb.ConnectionString,
            _ => { },
            mgmt => mgmt.EnablePayloadInspection = true,
            TestContext.CancellationToken);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        DeadLetterRouter dlqRouter = server.Services.GetRequiredService<DeadLetterRouter>();
        IMessageSerializer serializer = server.Services.GetRequiredService<IMessageSerializer>();

        EndpointTopologyModel endpoint = await engine.RegisterEndpointAsync(
            "dlq-mixed",
            cancellationToken: TestContext.CancellationToken);

        var baseTime = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        Guid[] typeAIds = [Guid.CreateVersion7(), Guid.CreateVersion7(), Guid.CreateVersion7(), Guid.CreateVersion7()];
        Guid[] typeBIds = [Guid.CreateVersion7(), Guid.CreateVersion7(), Guid.CreateVersion7(), Guid.CreateVersion7()];

        byte[] a1 = CreateValidDlqBytes(typeAIds[0], TypeAUrn, DeadLetterReason.RetryExhausted, "dlq-mixed", endpoint.ServiceUri, baseTime, 1);
        byte[] b1 = CreateValidDlqBytes(typeBIds[0], TypeBUrn, DeadLetterReason.NonRetryableException, "dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(1), 2);
        byte[] corruptRaw = Encoding.UTF8.GetBytes("<<<RAW-CORRUPT-F08-1>>>");
        byte[] a2 = CreateValidDlqBytes(typeAIds[1], TypeAUrn, DeadLetterReason.RetryExhausted, "dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(2), 3);
        byte[] b2 = CreateValidDlqBytes(typeBIds[1], TypeBUrn, DeadLetterReason.NonRetryableException, "dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(3), 4);
        byte[] a3 = CreateValidDlqBytes(typeAIds[2], TypeAUrn, DeadLetterReason.RetryExhausted, "dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(4), 5);
        byte[] corruptDeser = CreateDeserializationFailedDlqBytes("dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(5), 6);
        byte[] b3 = CreateValidDlqBytes(typeBIds[2], TypeBUrn, DeadLetterReason.NonRetryableException, "dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(6), 7);
        byte[] a4 = CreateValidDlqBytes(typeAIds[3], TypeAUrn, DeadLetterReason.RetryExhausted, "dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(7), 8);
        byte[] b4 = CreateValidDlqBytes(typeBIds[3], TypeBUrn, DeadLetterReason.NonRetryableException, "dlq-mixed", endpoint.ServiceUri, baseTime.AddMinutes(8), 9);

        await SeedRawDlqBodiesAsync(
            testDb.ConnectionString,
            engine.CurrentModel,
            endpoint,
            dlqRouter,
            [a1, b1, corruptRaw, a2, b2, a3, corruptDeser, b3, a4, b4],
            TestContext.CancellationToken);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        // 1. Filtered Peek returns exact 4 TypeA entries with ScannedCount >= 4
        DeadLetterPeekResponse? peek = await http.GetFromJsonAsync<DeadLetterPeekResponse>(
            $"/api/v1/endpoints/dlq-mixed/dlq?maxCount=20&messageType={Uri.EscapeDataString(TypeAUrn)}",
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(peek);
        Assert.AreEqual(4, peek.Count);
        Assert.IsGreaterThanOrEqualTo(4, peek.ScannedCount);
        CollectionAssert.AreEqual(typeAIds, peek.Messages.Select(static m => m.MessageId!.Value).ToArray());

        // 2. Selective Replay for TypeA replays exact 4 and preserves remaining 6 verbatim
        using HttpResponseMessage replayHttp = await http.PostAsJsonAsync(
            "/api/v1/endpoints/dlq-mixed/dlq/replay",
            new DeadLetterReplayRequest(MaxCount: 20, MessageType: TypeAUrn),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, replayHttp.StatusCode);

        DeadLetterReplayResponse? replay = await replayHttp.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(replay);
        Assert.AreEqual(4, replay.ReplayedCount);
        Assert.AreEqual(10, replay.ScannedCount);
        Assert.AreEqual(6, replay.SkippedCount);
        Assert.AreEqual(2, replay.SkippedUnparseableCount);
        CollectionAssert.AreEqual(typeAIds, replay.ReplayedMessageIds.ToArray());

        // 3. Remaining 6 entries stay verbatim in exact original FIFO order in [sb].[q_dlq_mixed_dlq]
        byte[][] expectedRemaining = [b1, corruptRaw, b2, corruptDeser, b3, b4];
        List<(Guid Handle, long Seq, byte[] Body)> remainingRows = await ReadDlqRowsAsync(
            testDb.ConnectionString,
            endpoint.DeadLetterQueueName,
            engine.CurrentModel.DlqMessageTypeUri,
            TestContext.CancellationToken);
        Assert.AreEqual(expectedRemaining.Length, remainingRows.Count);
        for (int i = 0; i < expectedRemaining.Length; i++)
        {
            Assert.IsTrue(
                remainingRows[i].Body.AsSpan().SequenceEqual(expectedRemaining[i]),
                $"Remaining DLQ entry at index {i} did not match verbatim expected FIFO bytes.");
        }

        // 4. Primary queue contains the exact 4 replayed TypeA messages
        IServiceBrokerTransport transport = server.Services.GetRequiredService<IServiceBrokerTransport>();
        List<Guid> primaryMessageIds = await ReceiveAllMessageIdsAsync(
            testDb.ConnectionString,
            transport,
            engine.CurrentModel.SchemaName,
            endpoint.QueueName,
            serializer,
            TestContext.CancellationToken);
        CollectionAssert.AreEqual(typeAIds, primaryMessageIds.ToArray());
    }

    [TestMethod]
    public async Task RepeatedReplayIncrementsDeadLetterReplayCountHeader()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            testDb.ConnectionString,
            _ => { },
            mgmt => mgmt.EnablePayloadInspection = true,
            TestContext.CancellationToken);

        var behavior = new RepeatedReplayBehavior();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(behavior);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "f08-replay-count-client";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint("dlq-replay-count", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(r => r.None());
                ep.ConfigureConsumer<RepeatedReplayConsumer>();
            });
        });

        using IHost clientHost = clientBuilder.Build();
        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint target = await bus.GetSendEndpointAsync("dlq-replay-count", TestContext.CancellationToken);
            await target.SendAsync(new ReplayCountCommand("RC-1"), TestContext.CancellationToken);

            // Attempt #1 fails -> DLQ
            await WaitForDlqCountAsync(http, "dlq-replay-count", expectedCount: 1, TestContext.CancellationToken);

            // Replay #1
            using HttpResponseMessage replay1Http = await http.PostAsJsonAsync(
                "/api/v1/endpoints/dlq-replay-count/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, replay1Http.StatusCode);
            DeadLetterReplayResponse? replay1 = await replay1Http.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(
                JsonOptions,
                TestContext.CancellationToken);
            Assert.IsNotNull(replay1);
            Assert.AreEqual(1, replay1.ReplayedCount);

            // Attempt #2 receives replay #1, asserts headers, and fails again -> DLQ
            IReadOnlyDictionary<string, string> replay1Headers = await behavior.SecondAttemptHeaders.Task
                .WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            Assert.AreEqual("1", replay1Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
            Assert.AreEqual("0", replay1Headers[ServiceBrokerHeaders.RedeliveryCount]);
            Assert.IsTrue(replay1Headers.ContainsKey(ServiceBrokerHeaders.ReplayedAt));
            Assert.IsFalse(replay1Headers.ContainsKey(ServiceBrokerHeaders.FaultExceptionType));
            Assert.IsFalse(replay1Headers.ContainsKey(ServiceBrokerHeaders.FaultMessage));
            Assert.IsFalse(replay1Headers.ContainsKey(ServiceBrokerHeaders.FaultStackTrace));
            Assert.IsFalse(replay1Headers.ContainsKey(ServiceBrokerHeaders.FaultTimestamp));
            Assert.IsFalse(replay1Headers.ContainsKey(ServiceBrokerHeaders.FaultHost));
            Assert.IsFalse(replay1Headers.ContainsKey(ServiceBrokerHeaders.RetryCount));

            await WaitForDlqCountAsync(http, "dlq-replay-count", expectedCount: 1, TestContext.CancellationToken);

            // Replay #2
            using HttpResponseMessage replay2Http = await http.PostAsJsonAsync(
                "/api/v1/endpoints/dlq-replay-count/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, replay2Http.StatusCode);
            DeadLetterReplayResponse? replay2 = await replay2Http.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(
                JsonOptions,
                TestContext.CancellationToken);
            Assert.IsNotNull(replay2);
            Assert.AreEqual(1, replay2.ReplayedCount);

            // Attempt #3 receives replay #2 and succeeds with sb-dlq-replay-count == "2"
            IReadOnlyDictionary<string, string> replay2Headers = await behavior.ThirdAttemptHeaders.Task
                .WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            Assert.AreEqual("2", replay2Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
            Assert.AreEqual("0", replay2Headers[ServiceBrokerHeaders.RedeliveryCount]);
            Assert.IsTrue(replay2Headers.ContainsKey(ServiceBrokerHeaders.ReplayedAt));
            Assert.IsFalse(replay2Headers.ContainsKey(ServiceBrokerHeaders.FaultExceptionType));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task TargetEndpointOverrideRoutesToRecoveryQueueAndRejectsNonExistentTarget()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("orders"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("orders-recovery"));
            },
            mgmt => mgmt.EnablePayloadInspection = true,
            TestContext.CancellationToken);

        ITopologyStateProvider topologyState = server.Services.GetRequiredService<ITopologyStateProvider>();
        await topologyState.InitializeAsync(TestContext.CancellationToken);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        DeadLetterRouter dlqRouter = server.Services.GetRequiredService<DeadLetterRouter>();
        IMessageSerializer serializer = server.Services.GetRequiredService<IMessageSerializer>();

        EndpointTopologyModel orders = engine.CurrentModel.Endpoints.Single(static e => e.EndpointName == "orders");
        EndpointTopologyModel recovery = engine.CurrentModel.Endpoints.Single(static e => e.EndpointName == "orders-recovery");

        Guid msgId = Guid.CreateVersion7();
        byte[] dlqBytes = CreateValidDlqBytes(
            msgId,
            TypeAUrn,
            DeadLetterReason.RetryExhausted,
            "orders",
            orders.ServiceUri,
            new DateTimeOffset(2026, 6, 2, 10, 0, 0, TimeSpan.Zero),
            1);

        await SeedRawDlqBodiesAsync(
            testDb.ConnectionString,
            engine.CurrentModel,
            orders,
            dlqRouter,
            [dlqBytes],
            TestContext.CancellationToken);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        // 1. Invalid TargetEndpoint returns 400 Bad Request and leaves DLQ untouched
        using HttpResponseMessage invalidResp = await http.PostAsJsonAsync(
            "/api/v1/endpoints/orders/dlq/replay",
            new DeadLetterReplayRequest(MaxCount: 10, TargetEndpoint: "does-not-exist"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, invalidResp.StatusCode);

        List<(Guid Handle, long Seq, byte[] Body)> untouchedRows = await ReadDlqRowsAsync(
            testDb.ConnectionString,
            orders.DeadLetterQueueName,
            engine.CurrentModel.DlqMessageTypeUri,
            TestContext.CancellationToken);
        Assert.AreEqual(1, untouchedRows.Count);
        Assert.IsTrue(untouchedRows[0].Body.AsSpan().SequenceEqual(dlqBytes));

        // 2. Valid TargetEndpoint override routes message to orders-recovery with sb-original-endpoint == "orders"
        using HttpResponseMessage validResp = await http.PostAsJsonAsync(
            "/api/v1/endpoints/orders/dlq/replay",
            new DeadLetterReplayRequest(MaxCount: 10, TargetEndpoint: "orders-recovery"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, validResp.StatusCode);
        DeadLetterReplayResponse? replay = await validResp.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(replay);
        Assert.AreEqual(1, replay.ReplayedCount);
        Assert.AreEqual("orders-recovery", replay.TargetEndpoint);

        // [sb].[q_orders] stays empty
        Assert.AreEqual(0L, await CountQueueMessagesAsync(testDb.ConnectionString, "sb", orders.QueueName, TestContext.CancellationToken));

        // [sb].[q_orders_recovery] receives message with sb-original-endpoint == "orders"
        IServiceBrokerTransport transport = server.Services.GetRequiredService<IServiceBrokerTransport>();
        await using var conn = new SqlConnection(testDb.ConnectionString);
        await conn.OpenAsync(TestContext.CancellationToken);
        await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken);
        IReadOnlyList<ReceivedBrokerMessage> received = await transport.ReceiveBatchAsync(
            SqlBrokerTransactionContext.Wrap(conn, tx),
            engine.CurrentModel.SchemaName,
            recovery.QueueName,
            batchSize: 5,
            waitTimeoutMs: 0,
            cancellationToken: TestContext.CancellationToken);
        await tx.CommitAsync(TestContext.CancellationToken);

        Assert.AreEqual(1, received.Count);
        MessageEnvelope env = serializer.DeserializeEnvelope(received[0].MessageBody);
        Assert.AreEqual(msgId, env.MessageId);
        Assert.AreEqual("orders", env.Headers[ServiceBrokerHeaders.OriginalEndpoint]);
        Assert.AreEqual("1", env.Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
    }

    [TestMethod]
    public async Task SelectivePurgeSupportsMessageIdsQueueEntryKeysReasonAndTimestampBounds()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            testDb.ConnectionString,
            _ => { },
            mgmt => mgmt.EnablePayloadInspection = true,
            TestContext.CancellationToken);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        DeadLetterRouter dlqRouter = server.Services.GetRequiredService<DeadLetterRouter>();

        EndpointTopologyModel endpoint = await engine.RegisterEndpointAsync(
            "dlq-purge",
            cancellationToken: TestContext.CancellationToken);

        Guid idPurge1 = Guid.CreateVersion7();
        Guid idPurge2 = Guid.CreateVersion7();
        Guid idOlder = Guid.CreateVersion7();
        Guid idMiddle = Guid.CreateVersion7();
        Guid idNewer = Guid.CreateVersion7();

        byte[] purge1 = CreateValidDlqBytes(idPurge1, TypeAUrn, DeadLetterReason.RetryExhausted, "dlq-purge", endpoint.ServiceUri, new DateTimeOffset(2026, 1, 10, 8, 0, 0, TimeSpan.Zero), 1);
        byte[] older = CreateValidDlqBytes(idOlder, TypeBUrn, DeadLetterReason.RetryExhausted, "dlq-purge", endpoint.ServiceUri, new DateTimeOffset(2026, 1, 1, 10, 0, 0, TimeSpan.Zero), 2);
        byte[] rawCorrupt = Encoding.UTF8.GetBytes("<<<RAW-CORRUPT-PURGE>>>");
        byte[] middle = CreateValidDlqBytes(idMiddle, TypeBUrn, DeadLetterReason.RetryExhausted, "dlq-purge", endpoint.ServiceUri, new DateTimeOffset(2026, 1, 2, 10, 0, 0, TimeSpan.Zero), 3);
        byte[] deserCorrupt = CreateDeserializationFailedDlqBytes("dlq-purge", endpoint.ServiceUri, new DateTimeOffset(2026, 1, 2, 12, 0, 0, TimeSpan.Zero), 4);
        byte[] purge2 = CreateValidDlqBytes(idPurge2, TypeAUrn, DeadLetterReason.NonRetryableException, "dlq-purge", endpoint.ServiceUri, new DateTimeOffset(2026, 1, 10, 9, 0, 0, TimeSpan.Zero), 5);
        byte[] newer = CreateValidDlqBytes(idNewer, TypeBUrn, DeadLetterReason.RetryExhausted, "dlq-purge", endpoint.ServiceUri, new DateTimeOffset(2026, 1, 3, 10, 0, 0, TimeSpan.Zero), 6);

        await SeedRawDlqBodiesAsync(
            testDb.ConnectionString,
            engine.CurrentModel,
            endpoint,
            dlqRouter,
            [purge1, older, rawCorrupt, middle, deserCorrupt, purge2, newer],
            TestContext.CancellationToken);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        // 1. Purge 2 specific MessageIds
        DeadLetterPurgeResponse byIds = await SendPurgeAsync(
            http,
            "dlq-purge",
            new DeadLetterPurgeRequest(Confirm: true, MaxCount: 20, MessageIds: [idPurge1, idPurge2]),
            TestContext.CancellationToken);
        Assert.AreEqual(2, byIds.PurgedCount);
        Assert.AreEqual(7, byIds.ScannedCount);
        Assert.AreEqual(5, byIds.SkippedCount);

        byte[][] afterByIds = [older, rawCorrupt, middle, deserCorrupt, newer];
        AssertDlqBytesEqual(
            afterByIds,
            await ReadDlqRowsAsync(testDb.ConnectionString, endpoint.DeadLetterQueueName, engine.CurrentModel.DlqMessageTypeUri, TestContext.CancellationToken));

        // 2. Purge 1 corrupt entry by QueueEntryKeys (the raw non-JSON entry)
        DeadLetterPeekResponse? peekBeforeKey = await http.GetFromJsonAsync<DeadLetterPeekResponse>(
            "/api/v1/endpoints/dlq-purge/dlq?maxCount=20",
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(peekBeforeKey);
        DeadLetterSummaryDto rawCorruptSummary = peekBeforeKey.Messages.First(static m => m.MessageId is null && m.RawBodyBase64 is not null);
        Assert.IsTrue(
            Encoding.UTF8.GetString(Convert.FromBase64String(rawCorruptSummary.RawBodyBase64!))
                .Contains("RAW-CORRUPT-PURGE", StringComparison.Ordinal));

        DeadLetterPurgeResponse byKey = await SendPurgeAsync(
            http,
            "dlq-purge",
            new DeadLetterPurgeRequest(
                Confirm: true,
                MaxCount: 20,
                QueueEntryKeys: [new DeadLetterQueueEntryKey(rawCorruptSummary.QueueConversationHandle, rawCorruptSummary.QueueMessageSequenceNumber)]),
            TestContext.CancellationToken);
        Assert.AreEqual(1, byKey.PurgedCount);

        byte[][] afterByKey = [older, middle, deserCorrupt, newer];
        AssertDlqBytesEqual(
            afterByKey,
            await ReadDlqRowsAsync(testDb.ConnectionString, endpoint.DeadLetterQueueName, engine.CurrentModel.DlqMessageTypeUri, TestContext.CancellationToken));

        // 3. Purge remaining corrupt entry by Reason = DeserializationFailed
        DeadLetterPurgeResponse byReason = await SendPurgeAsync(
            http,
            "dlq-purge",
            new DeadLetterPurgeRequest(Confirm: true, MaxCount: 20, Reason: DeadLetterReason.DeserializationFailed),
            TestContext.CancellationToken);
        Assert.AreEqual(1, byReason.PurgedCount);

        byte[][] afterByReason = [older, middle, newer];
        AssertDlqBytesEqual(
            afterByReason,
            await ReadDlqRowsAsync(testDb.ConnectionString, endpoint.DeadLetterQueueName, engine.CurrentModel.DlqMessageTypeUri, TestContext.CancellationToken));

        // 4. Timestamp-bounded selective purge (removes only middle entry)
        DeadLetterPurgeResponse byTimestamp = await SendPurgeAsync(
            http,
            "dlq-purge",
            new DeadLetterPurgeRequest(
                Confirm: true,
                MaxCount: 20,
                NewerThanUtc: new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero),
                OlderThanUtc: new DateTimeOffset(2026, 1, 2, 23, 59, 59, TimeSpan.Zero)),
            TestContext.CancellationToken);
        Assert.AreEqual(1, byTimestamp.PurgedCount);
        Assert.AreEqual(3, byTimestamp.ScannedCount);
        Assert.AreEqual(2, byTimestamp.SkippedCount);

        byte[][] afterByTimestamp = [older, newer];
        AssertDlqBytesEqual(
            afterByTimestamp,
            await ReadDlqRowsAsync(testDb.ConnectionString, endpoint.DeadLetterQueueName, engine.CurrentModel.DlqMessageTypeUri, TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task RepeatedZeroMatchFilteredOperationsLeaveSequenceNumbersUnchangedAndQueueEnabled()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            testDb.ConnectionString,
            _ => { },
            mgmt => mgmt.EnablePayloadInspection = true,
            TestContext.CancellationToken);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        DeadLetterRouter dlqRouter = server.Services.GetRequiredService<DeadLetterRouter>();

        EndpointTopologyModel endpoint = await engine.RegisterEndpointAsync(
            "dlq-zeromatch",
            cancellationToken: TestContext.CancellationToken);

        byte[] e1 = CreateValidDlqBytes(Guid.CreateVersion7(), TypeAUrn, DeadLetterReason.RetryExhausted, "dlq-zeromatch", endpoint.ServiceUri, new DateTimeOffset(2026, 6, 3, 10, 0, 0, TimeSpan.Zero), 1);
        byte[] e2 = CreateValidDlqBytes(Guid.CreateVersion7(), TypeBUrn, DeadLetterReason.NonRetryableException, "dlq-zeromatch", endpoint.ServiceUri, new DateTimeOffset(2026, 6, 3, 11, 0, 0, TimeSpan.Zero), 2);
        byte[] e3 = Encoding.UTF8.GetBytes("<<<RAW-ZEROMATCH-CORRUPT>>>");

        await SeedRawDlqBodiesAsync(
            testDb.ConnectionString,
            engine.CurrentModel,
            endpoint,
            dlqRouter,
            [e1, e2, e3],
            TestContext.CancellationToken);

        List<(Guid Handle, long Seq, byte[] Body)> baselineRows = await ReadDlqRowsAsync(
            testDb.ConnectionString,
            endpoint.DeadLetterQueueName,
            engine.CurrentModel.DlqMessageTypeUri,
            TestContext.CancellationToken);
        Assert.AreEqual(3, baselineRows.Count);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        // Execute 6 consecutive zero-match Replay calls and 6 consecutive zero-match Purge calls
        // (> SQL Server POISON_MESSAGE_HANDLING threshold of 5 consecutive RECEIVE+ROLLBACK cycles)
        for (int i = 0; i < 6; i++)
        {
            using HttpResponseMessage replayResp = await http.PostAsJsonAsync(
                "/api/v1/endpoints/dlq-zeromatch/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 20, MessageType: "urn:message:f08:never-matches:v1"),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, replayResp.StatusCode);
            DeadLetterReplayResponse? replay = await replayResp.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(
                JsonOptions,
                TestContext.CancellationToken);
            Assert.IsNotNull(replay);
            Assert.AreEqual(0, replay.ReplayedCount);
            Assert.AreEqual(3, replay.ScannedCount);
            Assert.AreEqual(3, replay.SkippedCount);

            DeadLetterPurgeResponse purge = await SendPurgeAsync(
                http,
                "dlq-zeromatch",
                new DeadLetterPurgeRequest(Confirm: true, MaxCount: 20, MessageType: "urn:message:f08:never-matches:v1"),
                TestContext.CancellationToken);
            Assert.AreEqual(0, purge.PurgedCount);
            Assert.AreEqual(3, purge.ScannedCount);
            Assert.AreEqual(3, purge.SkippedCount);
        }

        // Exact original (conversation_handle, message_sequence_number) must be 100% unchanged
        List<(Guid Handle, long Seq, byte[] Body)> afterRows = await ReadDlqRowsAsync(
            testDb.ConnectionString,
            endpoint.DeadLetterQueueName,
            engine.CurrentModel.DlqMessageTypeUri,
            TestContext.CancellationToken);
        Assert.AreEqual(baselineRows.Count, afterRows.Count);
        for (int i = 0; i < baselineRows.Count; i++)
        {
            Assert.AreEqual(baselineRows[i].Handle, afterRows[i].Handle, $"Conversation handle changed at row {i}.");
            Assert.AreEqual(baselineRows[i].Seq, afterRows[i].Seq, $"Message sequence number churned at row {i}.");
            Assert.IsTrue(afterRows[i].Body.AsSpan().SequenceEqual(baselineRows[i].Body), $"Body changed at row {i}.");
        }

        // SQL Server POISON_MESSAGE_HANDLING must NOT have disabled [sb].[q_dlq_zeromatch_dlq]
        bool isReceiveEnabled = await IsQueueReceiveEnabledAsync(
            testDb.ConnectionString,
            engine.CurrentModel.SchemaName,
            endpoint.DeadLetterQueueName,
            TestContext.CancellationToken);
        Assert.IsTrue(isReceiveEnabled, "DLQ is_receive_enabled must remain 1 after repeated zero-match filtered calls.");
    }

    [TestMethod]
    public async Task CustomDeadLetterEndpointRoutesReplaysAndValidatesWithScriptGenerator()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using IsolatedTestDatabase scriptDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("orders", DeadLetterEndpoint: "shared-errors"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("billing", DeadLetterEndpoint: "shared-errors"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("shared-errors"));
            },
            mgmt => mgmt.EnablePayloadInspection = true,
            TestContext.CancellationToken);

        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "f08-custom-dlq-client";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(r => r.None());
                ep.ConfigureConsumer<AlwaysFailOrderConsumer>();
            });
            cfg.ReceiveEndpoint("billing", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(r => r.None());
                ep.ConfigureConsumer<AlwaysFailBillingConsumer>();
            });
        });

        using IHost clientHost = clientBuilder.Build();
        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint ordersSend = await bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
            ISendEndpoint billingSend = await bus.GetSendEndpointAsync("billing", TestContext.CancellationToken);

            await ordersSend.SendAsync(new CustomDlqOrderCommand("ORD-CUSTOM-1"), TestContext.CancellationToken);
            await billingSend.SendAsync(new CustomDlqBillingCommand("BILL-CUSTOM-1"), TestContext.CancellationToken);

            // Wait until both messages land in shared-errors DLQ
            await WaitForDlqCountAsync(http, "shared-errors", expectedCount: 2, TestContext.CancellationToken);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }

        // 1. Source DLQs remain empty while shared-errors DLQ holds both entries
        Assert.AreEqual(0L, await CountQueueMessagesAsync(testDb.ConnectionString, "sb", "q_orders_dlq", TestContext.CancellationToken));
        Assert.AreEqual(0L, await CountQueueMessagesAsync(testDb.ConnectionString, "sb", "q_billing_dlq", TestContext.CancellationToken));
        Assert.AreEqual(2L, await CountQueueMessagesAsync(testDb.ConnectionString, "sb", "q_shared_errors_dlq", TestContext.CancellationToken));

        // 2. Diagnostics overview exposes DeadLetterEndpoint == "shared-errors" for orders and billing
        PipelineOverviewDto? overview = await http.GetFromJsonAsync<PipelineOverviewDto>(
            "/api/v1/diagnostics/overview",
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(overview);
        Assert.AreEqual("shared-errors", overview.Endpoints.Single(static e => e.EndpointName == "orders").DeadLetterEndpoint);
        Assert.AreEqual("shared-errors", overview.Endpoints.Single(static e => e.EndpointName == "billing").DeadLetterEndpoint);
        Assert.IsNull(overview.Endpoints.Single(static e => e.EndpointName == "shared-errors").DeadLetterEndpoint);

        // 3. Peek filtered by originalEndpoint=orders returns only the orders entry
        DeadLetterPeekResponse? ordersOnlyPeek = await http.GetFromJsonAsync<DeadLetterPeekResponse>(
            "/api/v1/endpoints/shared-errors/dlq?maxCount=20&originalEndpoint=orders",
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(ordersOnlyPeek);
        Assert.AreEqual(1, ordersOnlyPeek.Count);
        Assert.AreEqual("orders", ordersOnlyPeek.Messages[0].OriginalEndpoint);

        // 4. Replay with TargetEndpoint = null routes each message back to its own OriginalEndpoint
        using HttpResponseMessage replayResp = await http.PostAsJsonAsync(
            "/api/v1/endpoints/shared-errors/dlq/replay",
            new DeadLetterReplayRequest(MaxCount: 10, TargetEndpoint: null),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, replayResp.StatusCode);
        DeadLetterReplayResponse? replay = await replayResp.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(replay);
        Assert.AreEqual(2, replay.ReplayedCount);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        IServiceBrokerTransport transport = server.Services.GetRequiredService<IServiceBrokerTransport>();
        IMessageSerializer serializer = server.Services.GetRequiredService<IMessageSerializer>();

        List<MessageEnvelope> ordersReplayed = await ReceiveAllEnvelopesAsync(
            testDb.ConnectionString,
            transport,
            engine.CurrentModel.SchemaName,
            "q_orders",
            serializer,
            TestContext.CancellationToken);
        List<MessageEnvelope> billingReplayed = await ReceiveAllEnvelopesAsync(
            testDb.ConnectionString,
            transport,
            engine.CurrentModel.SchemaName,
            "q_billing",
            serializer,
            TestContext.CancellationToken);

        Assert.AreEqual(1, ordersReplayed.Count);
        Assert.AreEqual("orders", ordersReplayed[0].Headers[ServiceBrokerHeaders.OriginalEndpoint]);
        Assert.AreEqual("1", ordersReplayed[0].Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
        Assert.Contains("ORD-CUSTOM-1", ordersReplayed[0].Payload.GetRawText(), StringComparison.Ordinal);

        Assert.AreEqual(1, billingReplayed.Count);
        Assert.AreEqual("billing", billingReplayed[0].Headers[ServiceBrokerHeaders.OriginalEndpoint]);
        Assert.AreEqual("1", billingReplayed[0].Headers[ServiceBrokerHeaders.DeadLetterReplayCount]);
        Assert.Contains("BILL-CUSTOM-1", billingReplayed[0].Payload.GetRawText(), StringComparison.Ordinal);

        // 5. Execute TopologyScriptGenerator output on a fresh DB and verify ValidateOnly with schema version 2
        string provisioningScript = TopologyScriptGenerator.GenerateProvisioningScript(engine.CurrentModel);
        await ExecuteBatchedScriptAsync(scriptDb.ConnectionString, provisioningScript, TestContext.CancellationToken);

        await using ManagementTestServerHost validateServer = await ManagementTestServerHost.StartAsync(
            scriptDb.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                opt.Endpoints.Add(new EndpointTopologyDefinition("orders", DeadLetterEndpoint: "shared-errors"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("billing", DeadLetterEndpoint: "shared-errors"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("shared-errors"));
            },
            _ => { },
            TestContext.CancellationToken);

        using var validateHttp = new HttpClient { BaseAddress = validateServer.HttpAddress };
        using HttpResponseMessage validateResp = await validateHttp.PostAsync("/api/v1/topology/validate", content: null, TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, validateResp.StatusCode);
        TopologyValidationReport? report = await validateResp.Content.ReadFromJsonAsync<TopologyValidationReport>(
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(report);
        Assert.IsTrue(report.IsValid, $"Expected valid topology; errors: {string.Join("; ", report.Errors)}");
        Assert.AreEqual(2, TopologyModel.CurrentSchemaVersion);
        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, report.SchemaVersion);
    }

    private static byte[] CreateValidDlqBytes(
        Guid messageId,
        string messageTypeUrn,
        DeadLetterReason reason,
        string originalEndpoint,
        string originalServiceUri,
        DateTimeOffset deadLetteredAtUtc,
        long sequenceNumber)
    {
        using JsonDocument payloadDoc = JsonDocument.Parse(
            $$"""{"id":"{{messageId:D}}","seq":{{sequenceNumber.ToString(CultureInfo.InvariantCulture)}}}""");

        var envelope = new DeadLetterEnvelope(
            DlqVersion: DeadLetterEnvelope.CurrentVersion,
            DeadLetteredAt: deadLetteredAtUtc,
            Reason: reason,
            OriginalEndpoint: originalEndpoint,
            OriginalService: originalServiceUri,
            OriginalConversationHandle: Guid.NewGuid(),
            OriginalMessageSequenceNumber: sequenceNumber,
            Fault: new FaultMetadata("InvalidOperationException", $"Fault-{sequenceNumber}", null, 3, 0, "test-host"),
            OriginalEnvelope: new MessageEnvelope
            {
                MessageId = messageId,
                MessageType = messageTypeUrn,
                MessageTypes = [messageTypeUrn],
                SentAt = deadLetteredAtUtc.AddSeconds(-5),
                SourceService = "test-source",
                Payload = payloadDoc.RootElement.Clone(),
            },
            RawBodyBase64: null);

        return JsonSerializer.SerializeToUtf8Bytes(envelope, DlqJsonOptions);
    }

    private static byte[] CreateDeserializationFailedDlqBytes(
        string originalEndpoint,
        string originalServiceUri,
        DateTimeOffset deadLetteredAtUtc,
        long sequenceNumber)
    {
        var envelope = new DeadLetterEnvelope(
            DlqVersion: DeadLetterEnvelope.CurrentVersion,
            DeadLetteredAt: deadLetteredAtUtc,
            Reason: DeadLetterReason.DeserializationFailed,
            OriginalEndpoint: originalEndpoint,
            OriginalService: originalServiceUri,
            OriginalConversationHandle: Guid.NewGuid(),
            OriginalMessageSequenceNumber: sequenceNumber,
            Fault: new FaultMetadata("JsonException", "Corrupt envelope payload", null, 0, 0, "test-host"),
            OriginalEnvelope: null,
            RawBodyBase64: Convert.ToBase64String(Encoding.UTF8.GetBytes("<<<BAD-INNER-JSON>>>")));

        return JsonSerializer.SerializeToUtf8Bytes(envelope, DlqJsonOptions);
    }

    private static async Task SeedRawDlqBodiesAsync(
        string connectionString,
        ITopologyModel model,
        EndpointTopologyModel endpoint,
        DeadLetterRouter dlqRouter,
        IReadOnlyList<byte[]> bodies,
        CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(ct);

        SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
        foreach (byte[] body in bodies)
        {
            await dlqRouter.RequeueRawDeadLetterAsync(model, endpoint, txCtx, body, ct);
        }

        await tx.CommitAsync(ct);
    }

    private static async Task<List<(Guid Handle, long Seq, byte[] Body)>> ReadDlqRowsAsync(
        string connectionString,
        string dlqQueueName,
        string dlqMessageTypeUri,
        CancellationToken ct)
    {
        var rows = new List<(Guid Handle, long Seq, byte[] Body)>();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            $"""
            SELECT conversation_handle, message_sequence_number, CAST(message_body AS VARBINARY(MAX))
            FROM [sb].[{dlqQueueName}]
            WHERE message_type_name = @mt
            ORDER BY queuing_order ASC;
            """,
            conn);
        cmd.Parameters.AddWithValue("@mt", dlqMessageTypeUri);

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetGuid(0), reader.GetInt64(1), (byte[])reader[2]));
        }

        return rows;
    }

    private static void AssertDlqBytesEqual(
        byte[][] expected,
        List<(Guid Handle, long Seq, byte[] Body)> actual)
    {
        Assert.AreEqual(expected.Length, actual.Count);
        for (int i = 0; i < expected.Length; i++)
        {
            Assert.IsTrue(
                actual[i].Body.AsSpan().SequenceEqual(expected[i]),
                $"DLQ entry at index {i} did not match expected verbatim bytes.");
        }
    }

    private static async Task<DeadLetterPurgeResponse> SendPurgeAsync(
        HttpClient http,
        string endpointName,
        DeadLetterPurgeRequest request,
        CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Delete, $"/api/v1/endpoints/{endpointName}/dlq")
        {
            Content = JsonContent.Create(request, options: JsonOptions),
        };
        using HttpResponseMessage resp = await http.SendAsync(req, ct);
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        DeadLetterPurgeResponse? body = await resp.Content.ReadFromJsonAsync<DeadLetterPurgeResponse>(JsonOptions, ct);
        Assert.IsNotNull(body);
        return body;
    }

    private static async Task WaitForDlqCountAsync(
        HttpClient http,
        string endpointName,
        int expectedCount,
        CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < TimeSpan.FromSeconds(15))
        {
            DeadLetterPeekResponse? peek = await http.GetFromJsonAsync<DeadLetterPeekResponse>(
                $"/api/v1/endpoints/{endpointName}/dlq?maxCount=20",
                JsonOptions,
                ct);
            if (peek is not null && peek.Count >= expectedCount)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(150), ct);
        }

        Assert.Fail($"Timed out waiting for {expectedCount} DLQ entries on endpoint '{endpointName}'.");
    }

    private static async Task<List<Guid>> ReceiveAllMessageIdsAsync(
        string connectionString,
        IServiceBrokerTransport transport,
        string schemaName,
        string queueName,
        IMessageSerializer serializer,
        CancellationToken ct)
    {
        List<MessageEnvelope> envelopes = await ReceiveAllEnvelopesAsync(connectionString, transport, schemaName, queueName, serializer, ct);
        return envelopes.Select(static e => e.MessageId).ToList();
    }

    private static async Task<List<MessageEnvelope>> ReceiveAllEnvelopesAsync(
        string connectionString,
        IServiceBrokerTransport transport,
        string schemaName,
        string queueName,
        IMessageSerializer serializer,
        CancellationToken ct)
    {
        var envelopes = new List<MessageEnvelope>();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(ct);
        SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);

        while (true)
        {
            IReadOnlyList<ReceivedBrokerMessage> batch = await transport.ReceiveBatchAsync(
                txCtx,
                schemaName,
                queueName,
                batchSize: 64,
                waitTimeoutMs: 0,
                cancellationToken: ct);
            if (batch.Count == 0)
            {
                break;
            }

            foreach (ReceivedBrokerMessage msg in batch)
            {
                envelopes.Add(serializer.DeserializeEnvelope(msg.MessageBody));
            }
        }

        await tx.CommitAsync(ct);
        return envelopes;
    }

    private static async Task<long> CountQueueMessagesAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand($"SELECT COUNT(*) FROM [{schemaName}].[{queueName}];", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<bool> IsQueueReceiveEnabledAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT q.is_receive_enabled
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
            WHERE s.name = @schema AND q.name = @queue;
            """,
            conn);
        cmd.Parameters.AddWithValue("@schema", schemaName);
        cmd.Parameters.AddWithValue("@queue", queueName);
        object? result = await cmd.ExecuteScalarAsync(ct);
        Assert.IsNotNull(result, $"Queue [{schemaName}].[{queueName}] not found in sys.service_queues.");
        return Convert.ToBoolean(result, CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteBatchedScriptAsync(string connectionString, string script, CancellationToken ct)
    {
        string[] batches = GoBatchSplitterRegex().Split(script);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);

        foreach (string batch in batches)
        {
            if (string.IsNullOrWhiteSpace(batch))
            {
                continue;
            }

            await using var cmd = new SqlCommand(batch, conn);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    [GeneratedRegex(@"^\s*GO\s*$", RegexOptions.Multiline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex GoBatchSplitterRegex();

    private sealed class ManagementTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private ManagementTestServerHost(WebApplication app, Uri httpAddress, Uri grpcAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<ManagementTestServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configureSql,
            Action<ManagementOptions> configureMgmt,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                    configureSql(opt);
                },
                configureMgmt);
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            app.MapServiceBrokerManagementApi();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            return new ManagementTestServerHost(app, new Uri(addresses[0]), new Uri(addresses[1]));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:f08:replay-count:v1")]
    private sealed record ReplayCountCommand(string Id);

    private sealed class RepeatedReplayBehavior
    {
        private int _attempt;

        public TaskCompletionSource<IReadOnlyDictionary<string, string>> SecondAttemptHeaders { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<IReadOnlyDictionary<string, string>> ThirdAttemptHeaders { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int NextAttempt() => Interlocked.Increment(ref _attempt);
    }

    private sealed class RepeatedReplayConsumer(RepeatedReplayBehavior behavior) : IConsumer<ReplayCountCommand>
    {
        public Task ConsumeAsync(ConsumeContext<ReplayCountCommand> context, CancellationToken cancellationToken = default)
        {
            int attempt = behavior.NextAttempt();
            var snapshot = new Dictionary<string, string>(context.Headers, StringComparer.OrdinalIgnoreCase);

            if (attempt == 1)
            {
                throw new InvalidOperationException("Simulated failure #1 to enter DLQ.");
            }

            if (attempt == 2)
            {
                behavior.SecondAttemptHeaders.TrySetResult(snapshot);
                throw new InvalidOperationException("Simulated failure #2 after replay #1.");
            }

            behavior.ThirdAttemptHeaders.TrySetResult(snapshot);
            return Task.CompletedTask;
        }
    }

    [MessageType("urn:message:f08:custom-dlq-order:v1")]
    private sealed record CustomDlqOrderCommand(string OrderId);

    [MessageType("urn:message:f08:custom-dlq-billing:v1")]
    private sealed record CustomDlqBillingCommand(string BillingId);

    private sealed class AlwaysFailOrderConsumer : IConsumer<CustomDlqOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<CustomDlqOrderCommand> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException($"Simulated terminal order failure for {context.Message.OrderId}.");
    }

    private sealed class AlwaysFailBillingConsumer : IConsumer<CustomDlqBillingCommand>
    {
        public Task ConsumeAsync(ConsumeContext<CustomDlqBillingCommand> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException($"Simulated terminal billing failure for {context.Message.BillingId}.");
    }
}
