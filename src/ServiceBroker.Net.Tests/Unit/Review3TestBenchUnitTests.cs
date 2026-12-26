using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Google.Protobuf;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.TestBench.Api;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Mcp;
using ServiceBroker.Net.TestBench.Models;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Comprehensive unit tests for TestBench REST endpoints, <see cref="TestBenchClientOrchestrator"/>,
/// <see cref="TestBenchSqlInspector"/>, and all 8 <see cref="TestBenchMcpTools"/> methods (M14–M16, M19).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Review3TestBenchUnitTests
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task TestBenchRestEndpointsEnforceErrorContractsAndScrubSecretsAcrossAllRoutes()
    {
        const string secretPassword = "My,UltraSecret#Password!99";
        var stubHandler = new StubHttpMessageHandler(_ =>
            throw new HttpRequestException($"Upstream failed Password={secretPassword};Host=sql-internal"));

        await using TestBenchRestHarness harness = await CreateRestHarnessAsync(
            new TestBenchOptions
            {
                SqlConnectionString = $"Server=127.0.0.1,1;Database=OrdersProduction;User Id=sa;Password={secretPassword};Connect Timeout=1;",
                ServiceHttpUrl = "http://localhost:5999",
                ServiceGrpcUrl = "http://localhost:5998",
                AllowedTestDatabasePrefix = "sb_test_",
                AllowDestructiveOperations = false,
            },
            stubHandler,
            TestContext.CancellationToken);

        // 1. /sql/diagnostics with unreachable SQL server -> 503 with scrubbed password
        using HttpResponseMessage diagUnavailable = await harness.Client.GetAsync("/api/testbench/sql/diagnostics", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, diagUnavailable.StatusCode);
        string diagUnavailableBody = await diagUnavailable.Content.ReadAsStringAsync(TestContext.CancellationToken);
        Assert.IsFalse(diagUnavailableBody.Contains(secretPassword, StringComparison.Ordinal), "SQL password must be scrubbed from 503 response.");

        // 2. /overview when Management API fails -> 503 with scrubbed secret
        using HttpResponseMessage overviewResp = await harness.Client.GetAsync("/api/testbench/overview", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, overviewResp.StatusCode);
        string overviewBody = await overviewResp.Content.ReadAsStringAsync(TestContext.CancellationToken);
        Assert.IsFalse(overviewBody.Contains(secretPassword, StringComparison.Ordinal), "Secret must be scrubbed from /overview 503 response.");

        // 3. /messages/seed validation & safety errors: 400 & 403
        using HttpResponseMessage badTtlResp = await harness.Client.PostAsJsonAsync(
            "/api/testbench/messages/seed",
            new SeedMessagesRequest(Mode: "send", EndpointName: "orders", TimeToLiveMs: 0),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, badTtlResp.StatusCode);

        using HttpResponseMessage unknownModeResp = await harness.Client.PostAsJsonAsync(
            "/api/testbench/messages/seed",
            new SeedMessagesRequest(Mode: "unknown-mode", EndpointName: "orders"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, unknownModeResp.StatusCode);

        using HttpResponseMessage rawCorruptForbidden = await harness.Client.PostAsJsonAsync(
            "/api/testbench/messages/seed",
            new SeedMessagesRequest(Mode: "raw-corrupt", EndpointName: "orders", Payload: null!),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.Forbidden, rawCorruptForbidden.StatusCode);
        string rawCorruptBody = await rawCorruptForbidden.Content.ReadAsStringAsync(TestContext.CancellationToken);
        Assert.IsFalse(rawCorruptBody.Contains(secretPassword, StringComparison.Ordinal));

        // 4. /consumers/configure validation, structural rebuild, and DELETE 200/404
        using HttpResponseMessage badBehaviorResp = await harness.Client.PostAsJsonAsync(
            "/api/testbench/consumers/configure",
            new ConfigureConsumerRequest("ut-orders", Behavior: "succeedd"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, badBehaviorResp.StatusCode);

        using HttpResponseMessage badEndpointResp = await harness.Client.PostAsJsonAsync(
            "/api/testbench/consumers/configure",
            new ConfigureConsumerRequest("bad endpoint!", Behavior: "succeed"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, badEndpointResp.StatusCode);

        using HttpResponseMessage cfgInitial = await harness.Client.PostAsJsonAsync(
            "/api/testbench/consumers/configure",
            new ConfigureConsumerRequest("ut-struct", Behavior: "succeed", ConcurrencyLimit: 1, SubscribeToEvents: true),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, cfgInitial.StatusCode);

        // Structural update (ConcurrencyLimit 1 -> 3, SubscribeToEvents true -> false) rebuilds host cleanly
        using HttpResponseMessage cfgRebuild = await harness.Client.PostAsJsonAsync(
            "/api/testbench/consumers/configure",
            new ConfigureConsumerRequest("ut-struct", Behavior: "delay", DelayMs: 5, ConcurrencyLimit: 3, SubscribeToEvents: false),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, cfgRebuild.StatusCode);
        ConfigureConsumerResponse? rebuiltDto = await cfgRebuild.Content.ReadFromJsonAsync<ConfigureConsumerResponse>(JsonOptions, TestContext.CancellationToken);
        Assert.IsNotNull(rebuiltDto);
        Assert.AreEqual("delay", rebuiltDto.Behavior);
        Assert.IsTrue(rebuiltDto.IsRunning);

        using HttpResponseMessage capturedResp = await harness.Client.GetAsync("/api/testbench/consumers/ut-struct/captured", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, capturedResp.StatusCode);

        using HttpResponseMessage badCapturedResp = await harness.Client.GetAsync("/api/testbench/consumers/bad%20endpoint!/captured", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, badCapturedResp.StatusCode);

        using HttpResponseMessage deleteOk = await harness.Client.DeleteAsync("/api/testbench/consumers/ut-struct", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, deleteOk.StatusCode);

        using HttpResponseMessage deleteNotFound = await harness.Client.DeleteAsync("/api/testbench/consumers/ut-struct", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.NotFound, deleteNotFound.StatusCode);

        // 5. /faults/{action} 403 on non-test DB
        using HttpResponseMessage faultForbidden = await harness.Client.PostAsJsonAsync(
            "/api/testbench/faults/new-broker",
            new FaultInjectionRequest(),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.Forbidden, faultForbidden.StatusCode);
        string faultForbiddenBody = await faultForbidden.Content.ReadAsStringAsync(TestContext.CancellationToken);
        Assert.IsFalse(faultForbiddenBody.Contains(secretPassword, StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task TestBenchSqlDiagnosticsAndFaultsReturn400OnMalformedConnectionStringOrUnknownAction()
    {
        const string secret = "RawMalformed!Secret77";
        await using TestBenchRestHarness harness = await CreateRestHarnessAsync(
            new TestBenchOptions
            {
                SqlConnectionString = $"InvalidKey=1;Password={secret}",
                AllowedTestDatabasePrefix = "sb_test_",
            },
            new StubHttpMessageHandler(_ => new HttpResponseMessage(HttpStatusCode.OK)),
            TestContext.CancellationToken);

        using HttpResponseMessage diagResp = await harness.Client.GetAsync("/api/testbench/sql/diagnostics", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, diagResp.StatusCode);
        string diagBody = await diagResp.Content.ReadAsStringAsync(TestContext.CancellationToken);
        Assert.IsFalse(diagBody.Contains(secret, StringComparison.Ordinal), "Malformed connection string secret must be scrubbed.");

        await using TestBenchRestHarness validDbHarness = await CreateRestHarnessAsync(
            new TestBenchOptions
            {
                SqlConnectionString = "Server=127.0.0.1,1;Database=sb_test_unit;User Id=sa;Password=Dummy!1;Connect Timeout=1;",
                AllowedTestDatabasePrefix = "sb_test_",
            },
            new StubHttpMessageHandler(_ => new HttpResponseMessage(HttpStatusCode.OK)),
            TestContext.CancellationToken);

        using HttpResponseMessage unknownFault = await validDbHarness.Client.PostAsJsonAsync(
            "/api/testbench/faults/unknown-action",
            new FaultInjectionRequest(),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.BadRequest, unknownFault.StatusCode);
    }

    [TestMethod]
    public async Task TestBenchOrchestratorPropagatesTimeToLiveHandlesRequestTimeoutAndEnforcesDisposal()
    {
        await using FakeGrpcServerHost grpcHost = await FakeGrpcServerHost.StartAsync(TestContext.CancellationToken);

        var opts = Options.Create(new TestBenchOptions
        {
            SqlConnectionString = "Server=localhost;Database=OrdersProd;User Id=sa;Password=Secret!1;",
            ServiceGrpcUrl = grpcHost.Address.ToString(),
            ServiceHttpUrl = "http://localhost:5000",
        });

        var inspector = new TestBenchSqlInspector(opts);
        var orchestrator = new TestBenchClientOrchestrator(
            opts,
            inspector,
            new StubHttpClientFactory(new StubHttpMessageHandler(_ => new HttpResponseMessage(HttpStatusCode.OK))));

        try
        {
            // Verify TTL propagation on send, send-batch, publish, publish-batch
            SeedMessagesResponse sendRes = await orchestrator.SeedMessagesAsync(
                new SeedMessagesRequest(Mode: "send", EndpointName: "ttl-ep", Count: 1, KeyPrefix: "k", Payload: "p", TimeToLiveMs: 500),
                TestContext.CancellationToken);
            Assert.AreEqual(1, sendRes.SeededCount);

            SeedMessagesResponse batchRes = await orchestrator.SeedMessagesAsync(
                new SeedMessagesRequest(Mode: "send-batch", EndpointName: "ttl-ep", Count: 2, KeyPrefix: "kb", Payload: "pb", TimeToLiveMs: 750),
                TestContext.CancellationToken);
            Assert.AreEqual(2, batchRes.SeededCount);

            SeedMessagesResponse pubRes = await orchestrator.SeedMessagesAsync(
                new SeedMessagesRequest(Mode: "publish", Count: 1, KeyPrefix: "kp", Payload: "pp", TimeToLiveMs: 600),
                TestContext.CancellationToken);
            Assert.AreEqual(1, pubRes.SeededCount);

            SeedMessagesResponse pubBatchRes = await orchestrator.SeedMessagesAsync(
                new SeedMessagesRequest(Mode: "publish-batch", Count: 2, KeyPrefix: "kpb", Payload: "ppb", TimeToLiveMs: 800),
                TestContext.CancellationToken);
            Assert.AreEqual(2, pubBatchRes.SeededCount);

            Assert.AreEqual(3, grpcHost.SentEnvelopes.Count);
            Assert.AreEqual(3, grpcHost.PublishedEnvelopes.Count);
            Assert.IsTrue(grpcHost.SentEnvelopes.All(static e => e.ExpiresAt.HasValue && e.ExpiresAt.Value > e.SentAt));
            Assert.IsTrue(grpcHost.PublishedEnvelopes.All(static e => e.ExpiresAt.HasValue && e.ExpiresAt.Value > e.SentAt));

            // Verify RequestTimeoutException is caught cleanly in request mode
            grpcHost.SimulateRequestTimeout = true;
            SeedMessagesResponse timeoutRes = await orchestrator.SeedMessagesAsync(
                new SeedMessagesRequest(Mode: "request", EndpointName: "ttl-ep", TimeoutSeconds: 1),
                TestContext.CancellationToken);
            Assert.IsNotNull(timeoutRes.FaultDetail);
            Assert.StartsWith("RequestTimeout:", timeoutRes.FaultDetail, StringComparison.Ordinal);

            // Verify null raw-corrupt payload enforces safety guard before SQL
            await Assert.ThrowsExactlyAsync<TestBenchSafetyException>(
                () => orchestrator.SeedMessagesAsync(
                    new SeedMessagesRequest(Mode: "raw-corrupt", EndpointName: "orders", Count: 2, Payload: null!),
                    TestContext.CancellationToken));

            // Verify DynamicConsumerBehavior allowlist
            var behavior = new TestBenchClientOrchestrator.DynamicConsumerBehavior("ut", new ConfigureConsumerRequest("ut", Behavior: "succeed"));
            foreach (string validMode in new[] { "succeed", "fail-always", "fail-n-times", "delay", "fault" })
            {
                behavior.Update(new ConfigureConsumerRequest("ut", Behavior: validMode));
                Assert.AreEqual(validMode, behavior.Mode);
            }

            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
                () => behavior.Update(new ConfigureConsumerRequest("ut", Behavior: "bogus-mode")));
        }
        finally
        {
            // DisposeAsync must be idempotent and enforce ObjectDisposedException afterwards
            await orchestrator.DisposeAsync();
            await orchestrator.DisposeAsync();
        }

        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => orchestrator.GetPipelineOverviewAsync(TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => orchestrator.PeekDeadLettersAsync("orders", 10, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => orchestrator.ReplayDeadLettersAsync("orders", 10, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => orchestrator.SeedMessagesAsync(new SeedMessagesRequest(), TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => orchestrator.ConfigureConsumerAsync(new ConfigureConsumerRequest("orders"), TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => orchestrator.RemoveConsumerAsync("orders", TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task AllEightTestBenchMcpToolsDelegateCleanlyAndScrubSecretsWithoutInnerExceptions()
    {
        const string secret = "McpSecret!Password#88";
        Guid dlqMsgId = Guid.NewGuid();
        var overviewDto = new PipelineOverviewDto(
            ServiceInstanceId: "svc-1",
            SqlTarget: "localhost/sb_test_mcp",
            SchemaName: "sb",
            GeneratedAtUtc: DateTimeOffset.UtcNow,
            HealthStatus: "Healthy",
            ReadOnlyMode: false,
            PayloadInspectionEnabled: false,
            AllowAdministrativeDialogCleanup: false,
            ActiveGrpcStreams: 1,
            ActiveSqlWorkers: 2,
            RetryQueueDepth: 0,
            BusQueueDepth: 0,
            SchedulerQueueDepth: 0,
            PendingScheduledMessageCount: 0,
            Endpoints:
            [
                new EndpointDiagnosticsDto(
                    "orders",
                    "q_orders",
                    "//servicebroker.net/services/orders",
                    "q_orders_dlq",
                    "//servicebroker.net/services/orders/dlq",
                    true,
                    false,
                    0,
                    0,
                    0),
            ],
            Subscriptions: [],
            ConnectedClients: [],
            ConversationStates: [],
            TransmissionQueueErrors: []);
        var peekDto = new DeadLetterPeekResponse(
            "orders",
            PayloadInspectionEnabled: false,
            Count: 1,
            Messages:
            [
                new DeadLetterSummaryDto(
                    QueueConversationHandle: Guid.NewGuid(),
                    QueueMessageSequenceNumber: 1,
                    MessageId: dlqMsgId,
                    MessageType: "urn:message:orders:cmd:v1",
                    CorrelationId: Guid.NewGuid(),
                    DeadLetteredAtUtc: DateTimeOffset.UtcNow,
                    Reason: DeadLetterReason.RetryExhausted,
                    OriginalEndpoint: "orders",
                    ExceptionType: "InvalidOperationException",
                    FaultMessage: "boom",
                    RetryAttempts: 3,
                    RedeliveryAttempts: 0,
                    HostName: "node-1",
                    Headers: null,
                    Payload: null,
                    RawBodyBase64: null,
                    PayloadRedacted: true),
            ]);
        var replayDto = new DeadLetterReplayResponse("orders", 1, 0, [dlqMsgId]);

        var httpHandler = new StubHttpMessageHandler(req =>
        {
            string path = req.RequestUri!.AbsolutePath;
            if (path == "/api/v1/diagnostics/overview")
            {
                return JsonResponse(overviewDto);
            }

            if (path == "/api/v1/endpoints/orders/dlq")
            {
                return JsonResponse(peekDto);
            }

            if (path == "/api/v1/endpoints/orders/dlq/replay")
            {
                return JsonResponse(replayDto);
            }

            return new HttpResponseMessage(HttpStatusCode.NotFound);
        });

        var opts = Options.Create(new TestBenchOptions
        {
            SqlConnectionString = $"InvalidPart=1;Password={secret}",
            ServiceHttpUrl = "http://localhost:5000",
            ServiceGrpcUrl = "http://localhost:5998",
            AllowedTestDatabasePrefix = "sb_test_",
        });

        var inspector = new TestBenchSqlInspector(opts);
        await using var orchestrator = new TestBenchClientOrchestrator(opts, inspector, new StubHttpClientFactory(httpHandler));
        var mcpTools = new TestBenchMcpTools(orchestrator, inspector);

        // 1. get_pipeline_overview
        string overviewJson = await mcpTools.GetPipelineOverviewAsync(TestContext.CancellationToken);
        PipelineOverviewDto? parsedOverview = JsonSerializer.Deserialize<PipelineOverviewDto>(overviewJson, JsonOptions);
        Assert.IsNotNull(parsedOverview);
        Assert.AreEqual("Healthy", parsedOverview.HealthStatus);

        // 2. peek_dlq
        string peekJson = await mcpTools.PeekDlqAsync("orders", 10, TestContext.CancellationToken);
        DeadLetterPeekResponse? parsedPeek = JsonSerializer.Deserialize<DeadLetterPeekResponse>(peekJson, JsonOptions);
        Assert.IsNotNull(parsedPeek);
        Assert.AreEqual(1, parsedPeek.Count);

        // 3. replay_dlq
        string replayJson = await mcpTools.ReplayDlqAsync("orders", 10, TestContext.CancellationToken);
        DeadLetterReplayResponse? parsedReplay = JsonSerializer.Deserialize<DeadLetterReplayResponse>(replayJson, JsonOptions);
        Assert.IsNotNull(parsedReplay);
        Assert.AreEqual(1, parsedReplay.ReplayedCount);

        // 4. configure_test_consumer (valid & invalid)
        string cfgJson = await mcpTools.ConfigureTestConsumerAsync("mcp-orders", "succeed", 0, 0, 2, TestContext.CancellationToken);
        ConfigureConsumerResponse? parsedCfg = JsonSerializer.Deserialize<ConfigureConsumerResponse>(cfgJson, JsonOptions);
        Assert.IsNotNull(parsedCfg);
        Assert.IsTrue(parsedCfg.IsRunning);

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => mcpTools.ConfigureTestConsumerAsync("mcp-orders", "typo-mode", cancellationToken: TestContext.CancellationToken));

        // 5. get_captured_deliveries
        string capturedJson = mcpTools.GetCapturedDeliveries("mcp-orders");
        CapturedDeliveriesResponse? parsedCaptured = JsonSerializer.Deserialize<CapturedDeliveriesResponse>(capturedJson, JsonOptions);
        Assert.IsNotNull(parsedCaptured);
        Assert.AreEqual(0, parsedCaptured.Count);

        // 6. seed_test_messages (invalid timeToLiveMs & guarded raw-corrupt)
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => mcpTools.SeedTestMessagesAsync("send", "mcp-orders", timeToLiveMs: -5, cancellationToken: TestContext.CancellationToken));

        TestBenchSafetyException seedSafetyEx = await Assert.ThrowsExactlyAsync<TestBenchSafetyException>(
            () => mcpTools.SeedTestMessagesAsync("raw-corrupt", "mcp-orders", cancellationToken: TestContext.CancellationToken));
        Assert.IsNull(seedSafetyEx.InnerException);
        Assert.IsFalse(seedSafetyEx.Message.Contains(secret, StringComparison.Ordinal));

        // 7. query_sql_broker_dmvs (malformed connection string scrubbed, no inner exception)
        ServiceBrokerConfigurationException dmvEx = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => mcpTools.QuerySqlBrokerDmvsAsync(TestContext.CancellationToken));
        Assert.IsNull(dmvEx.InnerException);
        Assert.IsFalse(dmvEx.Message.Contains(secret, StringComparison.Ordinal));

        // 8. inject_guarded_fault (safety guard rejected & scrubbed)
        TestBenchSafetyException faultSafetyEx = await Assert.ThrowsExactlyAsync<TestBenchSafetyException>(
            () => mcpTools.InjectGuardedFaultAsync("new-broker", cancellationToken: TestContext.CancellationToken));
        Assert.IsNull(faultSafetyEx.InnerException);
        Assert.IsFalse(faultSafetyEx.Message.Contains(secret, StringComparison.Ordinal));

        // Also verify generic non-configuration exception from MCP HTTP call is scrubbed with no inner exception
        var failingOpts = Options.Create(new TestBenchOptions { ServiceHttpUrl = "http://localhost:5000" });
        await using var failingOrchestrator = new TestBenchClientOrchestrator(
            failingOpts,
            new TestBenchSqlInspector(failingOpts),
            new StubHttpClientFactory(new StubHttpMessageHandler(_ =>
                throw new HttpRequestException($"Connection failed Password={secret};Server=sql"))));
        var failingMcp = new TestBenchMcpTools(failingOrchestrator, new TestBenchSqlInspector(failingOpts));

        InvalidOperationException scrubbedEx = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => failingMcp.GetPipelineOverviewAsync(TestContext.CancellationToken));
        Assert.IsNull(scrubbedEx.InnerException);
        Assert.IsFalse(scrubbedEx.Message.Contains(secret, StringComparison.Ordinal));
    }

    private static HttpResponseMessage JsonResponse<T>(T value) =>
        new(HttpStatusCode.OK)
        {
            Content = JsonContent.Create(value, options: JsonOptions),
        };

    private static async Task<TestBenchRestHarness> CreateRestHarnessAsync(
        TestBenchOptions options,
        HttpMessageHandler handler,
        CancellationToken ct)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.ConfigureKestrel(kestrel =>
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1));
        builder.Services.AddSingleton<IOptions<TestBenchOptions>>(Options.Create(options));
        builder.Services.AddSingleton<IHttpClientFactory>(new StubHttpClientFactory(handler));
        builder.Services.AddSingleton<TestBenchSqlInspector>();
        builder.Services.AddSingleton<TestBenchClientOrchestrator>();
        builder.Services.AddSingleton<TestBenchBenchmarkRunner>();

        WebApplication app = builder.Build();
        app.MapTestBenchRestApi();
        await app.StartAsync(ct).ConfigureAwait(false);

        IServer server = app.Services.GetRequiredService<IServer>();
        string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
        var client = new HttpClient { BaseAddress = new Uri(address) };
        return new TestBenchRestHarness(app, client);
    }

    private sealed class TestBenchRestHarness(WebApplication app, HttpClient client) : IAsyncDisposable
    {
        public HttpClient Client { get; } = client;

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await app.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class StubHttpClientFactory(HttpMessageHandler handler) : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) => new(handler, disposeHandler: false);
    }

    private sealed class StubHttpMessageHandler(Func<HttpRequestMessage, HttpResponseMessage> responder) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(responder(request));
    }

    private sealed class FakeGrpcServerHost : IAsyncDisposable
    {
        private static readonly SystemTextJsonMessageSerializer Serializer = new();
        private readonly WebApplication _app;

        private FakeGrpcServerHost(WebApplication app, Uri address)
        {
            _app = app;
            Address = address;
        }

        public Uri Address { get; }
        public ConcurrentQueue<MessageEnvelope> SentEnvelopes { get; } = new();
        public ConcurrentQueue<MessageEnvelope> PublishedEnvelopes { get; } = new();
        public bool SimulateRequestTimeout { get; set; }

        public static async Task<FakeGrpcServerHost> StartAsync(CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Error);
            builder.WebHost.ConfigureKestrel(kestrel =>
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));

            WebApplication app = builder.Build();
            FakeGrpcServerHost? holder = null;

            app.MapPost("/servicebroker.v1.BrokerService/Send", async ctx =>
            {
                byte[] protoPayload = await ReadGrpcFrameAsync(ctx.Request.Body, ctx.RequestAborted).ConfigureAwait(false);
                foreach (byte[] envelopeBytes in ExtractOutboundEnvelopes(protoPayload, envelopesFieldNumber: 1))
                {
                    holder!.SentEnvelopes.Enqueue(Serializer.DeserializeEnvelope(envelopeBytes));
                }

                await WriteGrpcResponseAsync(ctx, []).ConfigureAwait(false);
            });

            app.MapPost("/servicebroker.v1.BrokerService/SendBatch", async ctx =>
            {
                byte[] protoPayload = await ReadGrpcFrameAsync(ctx.Request.Body, ctx.RequestAborted).ConfigureAwait(false);
                foreach (byte[] envelopeBytes in ExtractOutboundEnvelopes(protoPayload, envelopesFieldNumber: 1))
                {
                    holder!.SentEnvelopes.Enqueue(Serializer.DeserializeEnvelope(envelopeBytes));
                }

                await WriteGrpcResponseAsync(ctx, []).ConfigureAwait(false);
            });

            app.MapPost("/servicebroker.v1.BrokerService/Publish", async ctx =>
            {
                byte[] protoPayload = await ReadGrpcFrameAsync(ctx.Request.Body, ctx.RequestAborted).ConfigureAwait(false);
                foreach (byte[] envelopeBytes in ExtractOutboundEnvelopes(protoPayload, envelopesFieldNumber: 1))
                {
                    holder!.PublishedEnvelopes.Enqueue(Serializer.DeserializeEnvelope(envelopeBytes));
                }

                await WriteGrpcResponseAsync(ctx, []).ConfigureAwait(false);
            });

            app.MapPost("/servicebroker.v1.BrokerService/PublishBatch", async ctx =>
            {
                byte[] protoPayload = await ReadGrpcFrameAsync(ctx.Request.Body, ctx.RequestAborted).ConfigureAwait(false);
                foreach (byte[] envelopeBytes in ExtractOutboundEnvelopes(protoPayload, envelopesFieldNumber: 1))
                {
                    holder!.PublishedEnvelopes.Enqueue(Serializer.DeserializeEnvelope(envelopeBytes));
                }

                await WriteGrpcResponseAsync(ctx, []).ConfigureAwait(false);
            });

            app.MapPost("/servicebroker.v1.BrokerService/Request", async ctx =>
            {
                _ = await ReadGrpcFrameAsync(ctx.Request.Body, ctx.RequestAborted).ConfigureAwait(false);
                if (holder!.SimulateRequestTimeout)
                {
                    ctx.Response.StatusCode = StatusCodes.Status200OK;
                    ctx.Response.ContentType = "application/grpc";
                    ctx.Response.AppendTrailer("grpc-status", "4");
                    ctx.Response.AppendTrailer("grpc-message", "Simulated request deadline exceeded");
                    await ctx.Response.CompleteAsync().ConfigureAwait(false);
                    return;
                }

                await WriteGrpcResponseAsync(ctx, []).ConfigureAwait(false);
            });

            await app.StartAsync(ct).ConfigureAwait(false);
            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            holder = new FakeGrpcServerHost(app, new Uri(address));
            return holder;
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }

        private static async Task<byte[]> ReadGrpcFrameAsync(Stream body, CancellationToken ct)
        {
            byte[] header = new byte[5];
            await body.ReadExactlyAsync(header, ct).ConfigureAwait(false);
            int length = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(1, 4));
            byte[] payload = new byte[length];
            await body.ReadExactlyAsync(payload, ct).ConfigureAwait(false);
            return payload;
        }

        private static async Task WriteGrpcResponseAsync(HttpContext ctx, byte[] protoBytes)
        {
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            ctx.Response.ContentType = "application/grpc";
            ctx.Response.AppendTrailer("grpc-status", "0");

            byte[] frame = new byte[5 + protoBytes.Length];
            BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(1, 4), protoBytes.Length);
            protoBytes.CopyTo(frame, 5);
            await ctx.Response.Body.WriteAsync(frame, ctx.RequestAborted).ConfigureAwait(false);
        }

        private static List<byte[]> ExtractOutboundEnvelopes(byte[] protoPayload, int envelopesFieldNumber)
        {
            var envelopes = new List<byte[]>();
            var input = new CodedInputStream(protoPayload);
            uint tag;
            while ((tag = input.ReadTag()) != 0)
            {
                if (WireFormat.GetTagFieldNumber(tag) == envelopesFieldNumber)
                {
                    ByteString msgBytes = input.ReadBytes();
                    var nested = new CodedInputStream(msgBytes.ToByteArray());
                    uint nestedTag;
                    while ((nestedTag = nested.ReadTag()) != 0)
                    {
                        if (WireFormat.GetTagFieldNumber(nestedTag) == 4)
                        {
                            envelopes.Add(nested.ReadBytes().ToByteArray());
                        }
                        else
                        {
                            nested.SkipLastField();
                        }
                    }
                }
                else
                {
                    input.SkipLastField();
                }
            }

            return envelopes;
        }
    }
}
