using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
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
using ServiceBroker.Net.Service.WebUi;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 11 real SQL Server 2022 + ASP.NET Core HTTP/gRPC integration tests covering:
/// <c>IT-TOPO-04</c> (<c>GET /api/v1/topology/script</c> executes idempotently twice with zero credentials &amp; passes <c>POST /api/v1/topology/validate</c>),
/// <c>IT-REL-03</c> (Management API DLQ peek redaction, transactional DLQ replay &amp; purge, plus WebUI &amp; subscription management).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed partial class Phase11ManagementIntegrationTests
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ManagementApiTopologyScriptExecutesIdempotentlyTwiceAndPassesValidateOnly()
    {
        // IT-TOPO-04: FR-049, NFR-020
        await using IsolatedTestDatabase sourceDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using IsolatedTestDatabase targetDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        string sqlPassword = new SqlConnectionStringBuilder(sourceDb.ConnectionString).Password;

        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            sourceDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("mgmt-orders"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("mgmt-billing"));
            },
            _ => { },
            TestContext.CancellationToken);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        // 1. Export deterministic credential-free T-SQL script from GET /api/v1/topology/script
        TopologyScriptResponse? scriptResp = await http.GetFromJsonAsync<TopologyScriptResponse>(
            "/api/v1/topology/script",
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(scriptResp);
        Assert.IsFalse(string.IsNullOrWhiteSpace(scriptResp.Script));
        if (!string.IsNullOrEmpty(sqlPassword))
        {
            Assert.IsFalse(scriptResp.Script.Contains(sqlPassword, StringComparison.Ordinal), "Exported T-SQL script must contain zero credentials (NFR-020).");
        }

        // 2. Execute the EXACT exported T-SQL script TWICE consecutively against a fresh target SQL Server database
        await ExecuteBatchedScriptAsync(targetDb.ConnectionString, scriptResp.Script, TestContext.CancellationToken);
        int queueCountFirstRun = await CountSchemaQueuesAsync(targetDb.ConnectionString, "sb", TestContext.CancellationToken);

        await ExecuteBatchedScriptAsync(targetDb.ConnectionString, scriptResp.Script, TestContext.CancellationToken);
        int queueCountSecondRun = await CountSchemaQueuesAsync(targetDb.ConnectionString, "sb", TestContext.CancellationToken);

        Assert.IsGreaterThanOrEqualTo(6, queueCountFirstRun, "Expected bus, retry, 2 primary, and 2 DLQ queues.");
        Assert.AreEqual(queueCountFirstRun, queueCountSecondRun, "Second execution of exported T-SQL must produce identical catalog state (IT-TOPO-04).");

        // 3. Boot a ValidateOnly server against targetDb and call POST /api/v1/topology/validate
        await using ManagementTestServerHost validateServer = await ManagementTestServerHost.StartAsync(
            targetDb.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                opt.Endpoints.Add(new EndpointTopologyDefinition("mgmt-orders"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("mgmt-billing"));
            },
            _ => { },
            TestContext.CancellationToken);

        using var validateHttp = new HttpClient { BaseAddress = validateServer.HttpAddress };
        using HttpResponseMessage valResp = await validateHttp.PostAsync("/api/v1/topology/validate", content: null, TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, valResp.StatusCode);
        TopologyValidationReport? report = await valResp.Content.ReadFromJsonAsync<TopologyValidationReport>(JsonOptions, TestContext.CancellationToken);
        Assert.IsNotNull(report);
        Assert.IsTrue(report.IsValid, $"Expected valid topology after executing exported script; errors: {string.Join("; ", report.Errors)}");
        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, report.SchemaVersion);
    }

    [TestMethod]
    public async Task ManagementApiPeeksRedactedDlqReplaysTransactionallyAndServesUnauthenticatedWebUi()
    {
        // IT-REL-03 (API replay) + FR-048 + FR-049 + NFR-011
        const string sensitiveSecret = "TOP-SECRET-CUSTOMER-TOKEN-776655";

        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using ManagementTestServerHost server = await ManagementTestServerHost.StartAsync(
            testDb.ConnectionString,
            _ => { },
            mgmt =>
            {
                mgmt.EnablePayloadInspection = false; // Default metadata-only (NFR-011)
                mgmt.EnableWebUi = true;
            },
            TestContext.CancellationToken);

        var behavior = new ToggleableBehavior { ShouldFail = true };
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(behavior);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-mgmt-client";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint("mgmt-dlq-orders", ep => ep.ConfigureConsumer<ToggleableOrderConsumer>());
        });

        using IHost clientHost = clientBuilder.Build();
        using var http = new HttpClient { BaseAddress = server.HttpAddress };

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            // 1. Unauthenticated Monitoring WebUI renders HTML cleanly at GET / with security headers (FR-048, ADR-012)
            using HttpResponseMessage uiResp = await http.GetAsync("/", TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, uiResp.StatusCode);
            Assert.IsTrue(uiResp.Headers.TryGetValues("X-Frame-Options", out IEnumerable<string>? xfo) && xfo.Contains("DENY"));
            Assert.IsTrue(uiResp.Headers.TryGetValues("X-Content-Type-Options", out IEnumerable<string>? xcto) && xcto.Contains("nosniff"));
            Assert.IsTrue(uiResp.Headers.TryGetValues("Referrer-Policy", out IEnumerable<string>? rp) && rp.Contains("no-referrer"));
            Assert.IsTrue(
                uiResp.Headers.TryGetValues("Content-Security-Policy", out IEnumerable<string>? csp)
                && csp.Any(static v => v.Contains("frame-ancestors 'none'", StringComparison.Ordinal)));

            string uiHtml = await uiResp.Content.ReadAsStringAsync(TestContext.CancellationToken);
            Assert.Contains("ServiceBroker.NET", uiHtml, StringComparison.Ordinal);
            Assert.Contains("/api/v1/diagnostics/overview", uiHtml, StringComparison.Ordinal);

            // Missing DLQ queue returns 404 NotFound cleanly instead of unhandled 500
            using HttpResponseMessage missingDlqResp = await http.GetAsync("/api/v1/endpoints/nonexistent-ep/dlq", TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.NotFound, missingDlqResp.StatusCode);

            // 2. Send a valid command that fails to DLQ + inject corrupt raw bytes directly
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync("mgmt-dlq-orders", TestContext.CancellationToken);
            await orders.SendAsync(new MgmtOrderCommand("ORD-REPLAY-1", sensitiveSecret), TestContext.CancellationToken);

            BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
            await engine.SendAsync("mgmt-dlq-orders", Encoding.UTF8.GetBytes("<<<NOT-JSON>>>"), cancellationToken: TestContext.CancellationToken);

            // Wait until both messages land in DLQ
            DeadLetterPeekResponse? peek = null;
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(15))
            {
                peek = await http.GetFromJsonAsync<DeadLetterPeekResponse>(
                    "/api/v1/endpoints/mgmt-dlq-orders/dlq?maxCount=20",
                    JsonOptions,
                    TestContext.CancellationToken);
                if (peek is not null && peek.Count >= 2)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(150), TestContext.CancellationToken);
            }

            Assert.IsNotNull(peek);
            Assert.AreEqual(2, peek.Count);
            Assert.IsFalse(peek.PayloadInspectionEnabled);
            foreach (DeadLetterSummaryDto item in peek.Messages)
            {
                Assert.IsTrue(item.PayloadRedacted, "PayloadRedacted must be true by default.");
                Assert.IsNull(item.Payload, "Raw payload must be omitted by default (NFR-011).");
                Assert.IsNull(item.RawBodyBase64, "RawBodyBase64 must be omitted by default (NFR-011).");
            }

            string rawPeekJson = await http.GetStringAsync("/api/v1/endpoints/mgmt-dlq-orders/dlq?maxCount=20", TestContext.CancellationToken);
            Assert.IsFalse(rawPeekJson.Contains(sensitiveSecret, StringComparison.Ordinal), "Raw secret payload leaked in default DLQ peek JSON (NFR-011).");

            // 3. Overview reflects connected client, endpoint, and DLQ depth
            PipelineOverviewDto? overview = await http.GetFromJsonAsync<PipelineOverviewDto>(
                "/api/v1/diagnostics/overview",
                JsonOptions,
                TestContext.CancellationToken);
            Assert.IsNotNull(overview);
            Assert.IsTrue(overview.ConnectedClients.Any(static c => c.EndpointName == "mgmt-dlq-orders"));
            EndpointDiagnosticsDto epDiag = overview.Endpoints.Single(static e => e.EndpointName == "mgmt-dlq-orders");
            Assert.IsGreaterThanOrEqualTo(2L, epDiag.DeadLetterDepth);

            // 4. Switch consumer to succeed and call POST /api/v1/endpoints/mgmt-dlq-orders/dlq/replay (IT-REL-03)
            behavior.ShouldFail = false;
            using HttpResponseMessage replayHttp = await http.PostAsJsonAsync(
                "/api/v1/endpoints/mgmt-dlq-orders/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, replayHttp.StatusCode);
            DeadLetterReplayResponse? replayResult = await replayHttp.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(JsonOptions, TestContext.CancellationToken);
            Assert.IsNotNull(replayResult);
            Assert.AreEqual(1, replayResult.ReplayedCount, "Valid message must be replayed atomically.");
            Assert.AreEqual(1, replayResult.SkippedUnparseableCount, "Corrupt raw message must be skipped and preserved in DLQ.");

            // Consumer must process the replayed message cleanly with sb-replayed-at header and sb-redelivery-count == "0"
            (string OrderId, IReadOnlyDictionary<string, string> Headers) processed =
                await behavior.Succeeded.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            Assert.AreEqual("ORD-REPLAY-1", processed.OrderId);
            Assert.IsTrue(processed.Headers.ContainsKey(ServiceBrokerHeaders.ReplayedAt), "Replayed message must carry sb-replayed-at header.");
            Assert.AreEqual("0", processed.Headers[ServiceBrokerHeaders.RedeliveryCount]);
            Assert.IsFalse(processed.Headers.ContainsKey(ServiceBrokerHeaders.FaultExceptionType), "Fault headers must be stripped on replay.");

            // 5. Purge the remaining corrupt entry via DELETE /api/v1/endpoints/mgmt-dlq-orders/dlq
            using var purgeReq = new HttpRequestMessage(HttpMethod.Delete, "/api/v1/endpoints/mgmt-dlq-orders/dlq")
            {
                Content = JsonContent.Create(new DeadLetterPurgeRequest(Confirm: true, MaxCount: 10), options: JsonOptions),
            };
            using HttpResponseMessage purgeResp = await http.SendAsync(purgeReq, TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, purgeResp.StatusCode);
            DeadLetterPurgeResponse? purgeResult = await purgeResp.Content.ReadFromJsonAsync<DeadLetterPurgeResponse>(JsonOptions, TestContext.CancellationToken);
            Assert.IsNotNull(purgeResult);
            Assert.AreEqual(1, purgeResult.PurgedCount);

            // 6. Verify Subscriptions list & delete API (FR-049)
            IReadOnlyList<SubscriptionDto>? subs = await http.GetFromJsonAsync<IReadOnlyList<SubscriptionDto>>(
                "/api/v1/subscriptions",
                JsonOptions,
                TestContext.CancellationToken);
            Assert.IsNotNull(subs);
            SubscriptionDto sub = subs.Single(static s => s.EndpointName == "mgmt-dlq-orders");

            using var delSubReq = new HttpRequestMessage(HttpMethod.Delete, "/api/v1/subscriptions")
            {
                Content = JsonContent.Create(new DeleteSubscriptionRequest(sub.MessageType, sub.SubscriberService), options: JsonOptions),
            };
            using HttpResponseMessage delSubResp = await http.SendAsync(delSubReq, TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, delSubResp.StatusCode);

            IReadOnlyList<SubscriptionDto>? subsAfter = await http.GetFromJsonAsync<IReadOnlyList<SubscriptionDto>>(
                "/api/v1/subscriptions",
                JsonOptions,
                TestContext.CancellationToken);
            Assert.IsNotNull(subsAfter);
            Assert.IsFalse(subsAfter.Any(s => s.MessageType == sub.MessageType && s.SubscriberService == sub.SubscriberService));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ReplayDeadLettersPreservesRawCorruptBytesDeserializationFailedAndUnselectedEntriesVerbatim()
    {
        // Blocker #3 regression: unparseable raw DLQ bytes, DeserializationFailed (OriginalEnvelope == null),
        // and unselected filtered entries must remain intact in the DLQ without re-wrapping or counter inflation.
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
            "dlq-preserve",
            cancellationToken: TestContext.CancellationToken);

        var dlqJsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
        };

        byte[] rawCorruptDlqBytes = Encoding.UTF8.GetBytes("<<<RAW-NON-JSON-DLQ>>>");
        var deserializationFailedEntry = new DeadLetterEnvelope(
            DlqVersion: "1.0",
            DeadLetteredAt: new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero),
            Reason: DeadLetterReason.DeserializationFailed,
            OriginalEndpoint: "dlq-preserve",
            OriginalService: endpoint.ServiceUri,
            OriginalConversationHandle: Guid.NewGuid(),
            OriginalMessageSequenceNumber: 1,
            Fault: new FaultMetadata("JsonException", "Invalid JSON", null, 0, 0, "test-host"),
            OriginalEnvelope: null,
            RawBodyBase64: "PGJhZD4=");

        Guid unselectedId = Guid.CreateVersion7();
        Guid selectedId = Guid.CreateVersion7();

        using JsonDocument unselectedPayloadDoc = JsonDocument.Parse("""{"orderId":"ORD-KEEP","secretToken":"x"}""");
        using JsonDocument selectedPayloadDoc = JsonDocument.Parse("""{"orderId":"ORD-REPLAY","secretToken":"y"}""");

        byte[] unselectedBytes = JsonSerializer.SerializeToUtf8Bytes(
            new DeadLetterEnvelope(
                DlqVersion: "1.0",
                DeadLetteredAt: new DateTimeOffset(2026, 12, 1, 0, 1, 0, TimeSpan.Zero),
                Reason: DeadLetterReason.RetryExhausted,
                OriginalEndpoint: "dlq-preserve",
                OriginalService: endpoint.ServiceUri,
                OriginalConversationHandle: Guid.NewGuid(),
                OriginalMessageSequenceNumber: 2,
                Fault: new FaultMetadata("InvalidOperationException", "Keep me", null, 3, 0, "test-host"),
                OriginalEnvelope: new MessageEnvelope
                {
                    MessageId = unselectedId,
                    MessageType = "urn:message:it11:mgmt-order-command:v1",
                    MessageTypes = ["urn:message:it11:mgmt-order-command:v1"],
                    SentAt = DateTimeOffset.UtcNow,
                    SourceService = "test",
                    Payload = unselectedPayloadDoc.RootElement.Clone(),
                },
                RawBodyBase64: null),
            dlqJsonOptions);

        byte[] selectedBytes = JsonSerializer.SerializeToUtf8Bytes(
            new DeadLetterEnvelope(
                DlqVersion: "1.0",
                DeadLetteredAt: new DateTimeOffset(2026, 12, 1, 0, 2, 0, TimeSpan.Zero),
                Reason: DeadLetterReason.RetryExhausted,
                OriginalEndpoint: "dlq-preserve",
                OriginalService: endpoint.ServiceUri,
                OriginalConversationHandle: Guid.NewGuid(),
                OriginalMessageSequenceNumber: 3,
                Fault: new FaultMetadata("InvalidOperationException", "Replay me", null, 3, 0, "test-host"),
                OriginalEnvelope: new MessageEnvelope
                {
                    MessageId = selectedId,
                    MessageType = "urn:message:it11:mgmt-order-command:v1",
                    MessageTypes = ["urn:message:it11:mgmt-order-command:v1"],
                    SentAt = DateTimeOffset.UtcNow,
                    SourceService = "test",
                    Payload = selectedPayloadDoc.RootElement.Clone(),
                },
                RawBodyBase64: null),
            dlqJsonOptions);

        byte[] deserFailedBytes = JsonSerializer.SerializeToUtf8Bytes(deserializationFailedEntry, dlqJsonOptions);

        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(TestContext.CancellationToken);
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken);

            SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
            foreach (byte[] body in new[] { rawCorruptDlqBytes, deserFailedBytes, unselectedBytes, selectedBytes })
            {
                await dlqRouter.RequeueRawDeadLetterAsync(
                    engine.CurrentModel,
                    endpoint,
                    txCtx,
                    body,
                    TestContext.CancellationToken);
            }

            await tx.CommitAsync(TestContext.CancellationToken);
        }

        long deadLetteredBefore = dlqRouter.DeadLetteredCount;

        using var http = new HttpClient { BaseAddress = server.HttpAddress };
        using HttpResponseMessage replayResp = await http.PostAsJsonAsync(
            "/api/v1/endpoints/dlq-preserve/dlq/replay",
            new DeadLetterReplayRequest(MaxCount: 10, MessageIds: [selectedId]),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, replayResp.StatusCode);

        DeadLetterReplayResponse? replay = await replayResp.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(
            JsonOptions,
            TestContext.CancellationToken);
        Assert.IsNotNull(replay);
        Assert.AreEqual(1, replay.ReplayedCount);
        Assert.AreEqual(2, replay.SkippedUnparseableCount);
        Assert.AreEqual(1, replay.ReplayedMessageIds.Count);
        Assert.AreEqual(selectedId, replay.ReplayedMessageIds[0]);
        Assert.AreEqual(deadLetteredBefore, dlqRouter.DeadLetteredCount, "Preserving DLQ entries must not increment DeadLetteredCount.");

        // Verify all 3 non-replayed entries remain verbatim in [sb].[q_dlq_preserve_dlq]
        var remainingBodies = new List<byte[]>();
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(TestContext.CancellationToken);
            await using var cmd = new SqlCommand(
                "SELECT CAST(message_body AS VARBINARY(MAX)) FROM [sb].[q_dlq_preserve_dlq] WHERE message_type_name = @mt ORDER BY message_sequence_number;",
                conn);
            cmd.Parameters.AddWithValue("@mt", engine.CurrentModel.DlqMessageTypeUri);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(TestContext.CancellationToken);
            while (await reader.ReadAsync(TestContext.CancellationToken))
            {
                remainingBodies.Add((byte[])reader[0]);
            }
        }

        Assert.AreEqual(3, remainingBodies.Count, "Raw corrupt, DeserializationFailed, and unselected DLQ entries must all remain.");
        Assert.IsTrue(remainingBodies.Any(b => b.AsSpan().SequenceEqual(rawCorruptDlqBytes)), "Raw non-JSON DLQ bytes must be preserved verbatim.");
        Assert.IsTrue(remainingBodies.Any(b => b.AsSpan().SequenceEqual(deserFailedBytes)), "DeserializationFailed envelope must be preserved verbatim without re-wrapping.");
        Assert.IsTrue(remainingBodies.Any(b => b.AsSpan().SequenceEqual(unselectedBytes)), "Unselected valid DLQ entry must be preserved verbatim.");

        // Also confirm the selected message arrived on the target queue cleanly
        IServiceBrokerTransport transport = server.Services.GetRequiredService<IServiceBrokerTransport>();
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(TestContext.CancellationToken);
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken);
            IReadOnlyList<ReceivedBrokerMessage> replayedMsgs = await transport.ReceiveBatchAsync(
                SqlBrokerTransactionContext.Wrap(conn, tx),
                engine.CurrentModel.SchemaName,
                endpoint.QueueName,
                batchSize: 5,
                waitTimeoutMs: 0,
                cancellationToken: TestContext.CancellationToken);
            Assert.AreEqual(1, replayedMsgs.Count);
            MessageEnvelope replayedEnv = serializer.DeserializeEnvelope(replayedMsgs[0].MessageBody);
            Assert.AreEqual(selectedId, replayedEnv.MessageId);
            await tx.CommitAsync(TestContext.CancellationToken);
        }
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

    private static async Task<int> CountSchemaQueuesAsync(string connectionString, string schemaName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
            WHERE s.name = @schema AND q.is_ms_shipped = 0;
            """,
            conn);
        cmd.Parameters.AddWithValue("@schema", schemaName);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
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

            builder.Services.AddOpenApi();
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
            app.MapOpenApi();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            app.MapServiceBrokerManagementApi();
            app.MapServiceBrokerWebUi();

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

    [MessageType("urn:message:it11:mgmt-order-command:v1")]
    private sealed record MgmtOrderCommand(string OrderId, string SecretToken);

    private sealed class ToggleableBehavior
    {
        public volatile bool ShouldFail;
        public TaskCompletionSource<(string OrderId, IReadOnlyDictionary<string, string> Headers)> Succeeded { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ToggleableOrderConsumer(ToggleableBehavior behavior) : IConsumer<MgmtOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<MgmtOrderCommand> context, CancellationToken cancellationToken = default)
        {
            if (behavior.ShouldFail)
            {
                throw new InvalidOperationException("Simulated initial failure for DLQ replay test.");
            }

            behavior.Succeeded.TrySetResult((context.Message.OrderId, context.Headers));
            return Task.CompletedTask;
        }
    }
}
