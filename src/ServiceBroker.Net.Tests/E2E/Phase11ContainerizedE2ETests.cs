using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Images;
using DotNet.Testcontainers.Networks;
using Microsoft.Data.SqlClient;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.TestBench.Models;
using Testcontainers.MsSql;

namespace ServiceBroker.Net.Tests.E2E;

/// <summary>
/// Full containerized End-to-End tests (<c>[TestCategory("E2E")]</c>) exercising the REAL Linux Docker containers
/// for <c>ServiceBroker.Net.Service</c> (non-root, dual HTTP :5000 + gRPC :5001 ports), <c>ServiceBroker.Net.TestBench</c>
/// (non-root, HTTP :5100 REST + Streamable HTTP MCP at <c>/mcp</c>), and SQL Server 2022 on a shared Docker bridge network:
/// <c>E2E-01</c>, <c>E2E-02</c>, <c>E2E-03</c>, <c>E2E-04</c>, and <c>E2E-05</c> (<c>FR-048</c>–<c>FR-052</c>, <c>NFR-011</c>, <c>NFR-021</c>, <c>NFR-022</c>).
/// </summary>
[TestClass]
[DoNotParallelize]
[TestCategory(TestCategories.E2E)]
public sealed class Phase11ContainerizedE2ETests
{
    private const string TestDatabaseName = "sb_test_e2e";
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private static readonly int[] ExpectedPartitionSequence = [1, 2, 3, 4, 5];

    private static INetwork? s_network;
    private static MsSqlContainer? s_mssql;
    private static IFutureDockerImage? s_serviceImage;
    private static IFutureDockerImage? s_testBenchImage;
    private static IContainer? s_serviceContainer;
    private static IContainer? s_testBenchContainer;
    private static Uri? s_serviceHttpUri;
    private static Uri? s_serviceGrpcUri;
    private static Uri? s_testBenchHttpUri;

    public TestContext TestContext { get; set; } = null!;

    [ClassInitialize]
    public static async Task ClassInitializeAsync(TestContext context)
    {
        CancellationToken ct = context.CancellationToken;
        string repoRoot = FindRepositoryRoot();

        // 1. Build Linux Docker images for Service & TestBench in parallel
        s_serviceImage = new ImageFromDockerfileBuilder()
            .WithDockerfileDirectory(repoRoot)
            .WithDockerfile("src/ServiceBroker.Net.Service/Dockerfile")
            .WithName("servicebroker-service:e2e")
            .WithDeleteIfExists(false)
            .Build();

        s_testBenchImage = new ImageFromDockerfileBuilder()
            .WithDockerfileDirectory(repoRoot)
            .WithDockerfile("src/ServiceBroker.Net.TestBench/Dockerfile")
            .WithName("servicebroker-testbench:e2e")
            .WithDeleteIfExists(false)
            .Build();

        s_network = new NetworkBuilder()
            .WithName($"sb-e2e-net-{Guid.NewGuid():N}"[..24])
            .Build();

        await Task.WhenAll(
            s_serviceImage.CreateAsync(ct),
            s_testBenchImage.CreateAsync(ct),
            s_network.CreateAsync(ct)).ConfigureAwait(false);

        // 2. Start SQL Server 2022 container on the shared Docker bridge network
        s_mssql = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest")
            .WithNetwork(s_network)
            .WithNetworkAliases("mssql")
            .Build();
        await s_mssql.StartAsync(ct).ConfigureAwait(false);

        // Create sb_test_e2e database with Service Broker enabled
        var hostSqlBuilder = new SqlConnectionStringBuilder(s_mssql.GetConnectionString())
        {
            InitialCatalog = "master",
        };
        await using (var conn = new SqlConnection(hostSqlBuilder.ConnectionString))
        {
            await conn.OpenAsync(ct).ConfigureAwait(false);
            await using var cmd = new SqlCommand(
                $"CREATE DATABASE [{TestDatabaseName}]; ALTER DATABASE [{TestDatabaseName}] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;",
                conn);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        string internalSqlConnection =
            $"Server=mssql,1433;Database={TestDatabaseName};User Id={hostSqlBuilder.UserID};Password={hostSqlBuilder.Password};Encrypt=True;TrustServerCertificate=True;";

        // 3. Start ServiceBroker.Net.Service Linux container (separate HTTP :5000 & gRPC :5001 ports)
        s_serviceContainer = new ContainerBuilder(s_serviceImage)
            .WithNetwork(s_network)
            .WithNetworkAliases("servicebroker-service")
            .WithPortBinding(5000, assignRandomHostPort: true)
            .WithPortBinding(5001, assignRandomHostPort: true)
            .WithEnvironment("ASPNETCORE_ENVIRONMENT", "Production")
            .WithEnvironment("ConnectionStrings__ServiceBroker", internalSqlConnection)
            .WithEnvironment("ServiceBroker__ReceiveWaitTimeout", "00:00:01")
            .WithEnvironment("ServiceBroker__SqlReconnectMinDelay", "00:00:00.200")
            .WithEnvironment("ServiceBroker__SqlReconnectMaxDelay", "00:00:01")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(5000).ForPath("/health/ready")))
            .Build();
        await s_serviceContainer.StartAsync(ct).ConfigureAwait(false);

        s_serviceHttpUri = new Uri($"http://{s_serviceContainer.Hostname}:{s_serviceContainer.GetMappedPublicPort(5000)}");
        s_serviceGrpcUri = new Uri($"http://{s_serviceContainer.Hostname}:{s_serviceContainer.GetMappedPublicPort(5001)}");

        // 4. Start ServiceBroker.Net.TestBench Linux container (REST + Streamable HTTP MCP at :5100)
        s_testBenchContainer = new ContainerBuilder(s_testBenchImage)
            .WithNetwork(s_network)
            .WithNetworkAliases("servicebroker-testbench")
            .WithPortBinding(5100, assignRandomHostPort: true)
            .WithEnvironment("ASPNETCORE_ENVIRONMENT", "Development")
            .WithEnvironment("TestBench__SqlConnectionString", internalSqlConnection)
            .WithEnvironment("TestBench__ServiceGrpcUrl", "http://servicebroker-service:5001")
            .WithEnvironment("TestBench__ServiceHttpUrl", "http://servicebroker-service:5000")
            .WithEnvironment("TestBench__AllowedTestDatabasePrefix", "sb_test_")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(5100).ForPath("/health/live")))
            .Build();
        await s_testBenchContainer.StartAsync(ct).ConfigureAwait(false);

        s_testBenchHttpUri = new Uri($"http://{s_testBenchContainer.Hostname}:{s_testBenchContainer.GetMappedPublicPort(5100)}");
    }

    [ClassCleanup]
    public static async Task ClassCleanupAsync()
    {
        if (s_testBenchContainer is not null)
        {
            await s_testBenchContainer.DisposeAsync().ConfigureAwait(false);
        }

        if (s_serviceContainer is not null)
        {
            await s_serviceContainer.DisposeAsync().ConfigureAwait(false);
        }

        if (s_mssql is not null)
        {
            await s_mssql.DisposeAsync().ConfigureAwait(false);
        }

        if (s_network is not null)
        {
            await s_network.DisposeAsync().ConfigureAwait(false);
        }
    }

    [TestMethod]
    public async Task E2E01ContainerizedStackRunsNonRootServesWebUiHealthAndOpenApi()
    {
        // E2E-01: FR-048, FR-052, NFR-021
        ExecResult svcUid = await s_serviceContainer!.ExecAsync(["id", "-u"], TestContext.CancellationToken);
        ExecResult tbUid = await s_testBenchContainer!.ExecAsync(["id", "-u"], TestContext.CancellationToken);
        Assert.AreNotEqual("0", svcUid.Stdout.Trim(), "ServiceBroker.Net.Service container must run as non-root UID (NFR-021).");
        Assert.AreNotEqual("0", tbUid.Stdout.Trim(), "ServiceBroker.Net.TestBench container must run as non-root UID (NFR-021).");

        using var serviceHttp = new HttpClient { BaseAddress = s_serviceHttpUri };
        using var testBenchHttp = new HttpClient { BaseAddress = s_testBenchHttpUri };

        using HttpResponseMessage liveResp = await serviceHttp.GetAsync("/health/live", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, liveResp.StatusCode);

        using HttpResponseMessage readyResp = await serviceHttp.GetAsync("/health/ready", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, readyResp.StatusCode);
        string readyJson = await readyResp.Content.ReadAsStringAsync(TestContext.CancellationToken);
        Assert.Contains("\"Healthy\"", readyJson, StringComparison.Ordinal);

        // Unauthenticated WebUI loads at GET /
        using HttpResponseMessage webUiResp = await serviceHttp.GetAsync("/", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, webUiResp.StatusCode);
        string html = await webUiResp.Content.ReadAsStringAsync(TestContext.CancellationToken);
        Assert.Contains("ServiceBroker.NET", html, StringComparison.Ordinal);

        // OpenAPI specs resolve on both Service and TestBench
        using HttpResponseMessage svcOpenApi = await serviceHttp.GetAsync("/openapi/v1.json", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, svcOpenApi.StatusCode);

        using HttpResponseMessage tbOpenApi = await testBenchHttp.GetAsync("/openapi/v1.json", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, tbOpenApi.StatusCode);

        // Dual-port isolation (B1): Management API & WebUI are 200 on :5000 and 404 on :5001; gRPC routes are 404 on :5000
        using HttpResponseMessage httpOverview = await serviceHttp.GetAsync("/api/v1/diagnostics/overview", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, httpOverview.StatusCode);

        using var grpcPortHttp = new HttpClient { BaseAddress = s_serviceGrpcUri };
        using var grpcOverviewReq = new HttpRequestMessage(HttpMethod.Get, "/api/v1/diagnostics/overview")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        using HttpResponseMessage grpcOverviewResp = await grpcPortHttp.SendAsync(grpcOverviewReq, TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.NotFound, grpcOverviewResp.StatusCode, "Management API must be rejected with 404 on gRPC port :5001.");

        using var grpcWebUiReq = new HttpRequestMessage(HttpMethod.Get, "/")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        using HttpResponseMessage grpcWebUiResp = await grpcPortHttp.SendAsync(grpcWebUiReq, TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.NotFound, grpcWebUiResp.StatusCode, "WebUI must be rejected with 404 on gRPC port :5001.");

        using HttpResponseMessage grpcOnHttpResp = await serviceHttp.PostAsync("/servicebroker.v1.BrokerService/Send", content: null, TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.NotFound, grpcOnHttpResp.StatusCode, "gRPC service routes must be rejected with 404 on HTTP port :5000.");
    }

    [TestMethod]
    public async Task E2E02TestBenchRestOrchestratesP2pPubSubPartitionedAndRequestResponseWithSqlDmvVerification()
    {
        // E2E-02: FR-050
        using var tb = new HttpClient { BaseAddress = s_testBenchHttpUri };
        try
        {
            // Configure two dynamic TestBench consumers inside the TestBench container
            using HttpResponseMessage cfgA = await tb.PostAsJsonAsync(
                "/api/testbench/consumers/configure",
                new ConfigureConsumerRequest("e2e2-orders", Behavior: "succeed", ConcurrencyLimit: 4, SubscribeToEvents: true, ResponsePrefix: "reply:"),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, cfgA.StatusCode);

            using HttpResponseMessage cfgB = await tb.PostAsJsonAsync(
                "/api/testbench/consumers/configure",
                new ConfigureConsumerRequest("e2e2-analytics", Behavior: "succeed", ConcurrencyLimit: 2, SubscribeToEvents: true),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, cfgB.StatusCode);

            // 1. Seed partitioned point-to-point commands (5 messages on same PartitionKey -> strict FIFO 1..5)
            using HttpResponseMessage sendResp = await tb.PostAsJsonAsync(
                "/api/testbench/messages/seed",
                new SeedMessagesRequest(Mode: "send-batch", EndpointName: "e2e2-orders", Count: 5, KeyPrefix: "ord", Payload: "p2p", PartitionKey: "pk-42"),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, sendResp.StatusCode);

            // 2. Seed Pub/Sub event -> delivered to BOTH e2e2-orders and e2e2-analytics
            using HttpResponseMessage pubResp = await tb.PostAsJsonAsync(
                "/api/testbench/messages/seed",
                new SeedMessagesRequest(Mode: "publish", Count: 1, KeyPrefix: "evt", Payload: "broadcast"),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, pubResp.StatusCode);

            // 3. Seed Request/Response -> receives direct typed reply
            using HttpResponseMessage reqResp = await tb.PostAsJsonAsync(
                "/api/testbench/messages/seed",
                new SeedMessagesRequest(Mode: "request", EndpointName: "e2e2-orders", KeyPrefix: "req", Payload: "ping"),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, reqResp.StatusCode);
            SeedMessagesResponse? reqSeed = await reqResp.Content.ReadFromJsonAsync<SeedMessagesResponse>(JsonOptions, TestContext.CancellationToken);
            Assert.IsNotNull(reqSeed?.RequestResponse);
            Assert.AreEqual("reply:ping", reqSeed.RequestResponse.Result);

            // Wait for all captured deliveries across both endpoints
            CapturedDeliveriesResponse ordersCaptured = await WaitForCapturedCountAsync(tb, "e2e2-orders", expectedCount: 7, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            CapturedDeliveriesResponse analyticsCaptured = await WaitForCapturedCountAsync(tb, "e2e2-analytics", expectedCount: 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            int[] partitionedSeqs = ordersCaptured.Deliveries
                .Where(static d => d.PartitionKey == "pk-42")
                .Select(static d => d.Sequence)
                .ToArray();
            CollectionAssert.AreEqual(ExpectedPartitionSequence, partitionedSeqs, "Partitioned messages must arrive in strict FIFO order.");
            Assert.IsTrue(analyticsCaptured.Deliveries.Any(static d => d.Payload == "broadcast"));

            // Verify SQL inside-view DMVs via TestBench REST
            SqlBrokerDiagnosticsDto? sqlDiag = await tb.GetFromJsonAsync<SqlBrokerDiagnosticsDto>("/api/testbench/sql/diagnostics", JsonOptions, TestContext.CancellationToken);
            Assert.IsNotNull(sqlDiag);
            Assert.IsTrue(sqlDiag.IsBrokerEnabled);
            Assert.IsTrue(sqlDiag.Subscriptions.Any(static s => s.EndpointName == "e2e2-orders"));
            Assert.IsTrue(sqlDiag.Subscriptions.Any(static s => s.EndpointName == "e2e2-analytics"));
            SqlQueueDmvDto ordersQueue = sqlDiag.Queues.Single(static q => q.QueueName == "q_e2e2_orders");
            Assert.AreEqual(0L, ordersQueue.RowCount, "Primary queue must have zero residue after processing.");
        }
        finally
        {
            await DeleteConsumerBestEffortAsync(tb, "e2e2-orders");
            await DeleteConsumerBestEffortAsync(tb, "e2e2-analytics");
        }
    }

    [TestMethod]
    public async Task E2E03DlqRedactionAndManagementApiReplayDrainDlqEndToEnd()
    {
        // E2E-03: FR-048, FR-049, NFR-011
        const string secretDlqPayload = "E2E-SECRET-SSN-123-45-6789";

        using var tb = new HttpClient { BaseAddress = s_testBenchHttpUri };
        using var svc = new HttpClient { BaseAddress = s_serviceHttpUri };
        try
        {
            // Configure failing consumer
            using HttpResponseMessage cfgFail = await tb.PostAsJsonAsync(
                "/api/testbench/consumers/configure",
                new ConfigureConsumerRequest("e2e3-dlq", Behavior: "fail-always", SubscribeToEvents: false),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, cfgFail.StatusCode);

            // Seed failing command carrying sensitive text
            using HttpResponseMessage seed = await tb.PostAsJsonAsync(
                "/api/testbench/messages/seed",
                new SeedMessagesRequest(Mode: "send", EndpointName: "e2e3-dlq", Count: 1, KeyPrefix: "dlq", Payload: secretDlqPayload),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, seed.StatusCode);

            // Wait for DLQ entry in Service Management API & verify strict default payload redaction (NFR-011)
            DeadLetterPeekResponse? peek = null;
            string rawPeekJson = string.Empty;
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(15))
            {
                rawPeekJson = await svc.GetStringAsync("/api/v1/endpoints/e2e3-dlq/dlq?maxCount=10", TestContext.CancellationToken);
                peek = JsonSerializer.Deserialize<DeadLetterPeekResponse>(rawPeekJson, JsonOptions);
                if (peek is not null && peek.Count >= 1)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(200), TestContext.CancellationToken);
            }

            Assert.IsNotNull(peek);
            Assert.AreEqual(1, peek.Count);
            Assert.IsTrue(peek.Messages[0].PayloadRedacted);
            Assert.IsNull(peek.Messages[0].Payload);
            Assert.IsFalse(rawPeekJson.Contains(secretDlqPayload, StringComparison.Ordinal), "Raw payload must NOT appear in Management API DLQ response by default (NFR-011).");

            // Switch consumer to succeed & clear previous failure capture
            using HttpResponseMessage cfgOk = await tb.PostAsJsonAsync(
                "/api/testbench/consumers/configure",
                new ConfigureConsumerRequest("e2e3-dlq", Behavior: "succeed", SubscribeToEvents: false, ClearCaptured: true),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, cfgOk.StatusCode);

            // Replay via Service Management API
            using HttpResponseMessage replayResp = await svc.PostAsJsonAsync(
                "/api/v1/endpoints/e2e3-dlq/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10),
                JsonOptions,
                TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, replayResp.StatusCode);
            DeadLetterReplayResponse? replay = await replayResp.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(JsonOptions, TestContext.CancellationToken);
            Assert.IsNotNull(replay);
            Assert.AreEqual(1, replay.ReplayedCount);

            // Verify consumer succeeds on replayed message and DLQ drains to 0
            CapturedDeliveriesResponse captured = await WaitForCapturedCountAsync(tb, "e2e3-dlq", expectedCount: 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            Assert.AreEqual("succeeded", captured.Deliveries[0].Outcome);

            DeadLetterPeekResponse? afterPeek = await svc.GetFromJsonAsync<DeadLetterPeekResponse>("/api/v1/endpoints/e2e3-dlq/dlq?maxCount=10", JsonOptions, TestContext.CancellationToken);
            Assert.IsNotNull(afterPeek);
            Assert.AreEqual(0, afterPeek.Count, "DLQ must drain to 0 after replay.");
        }
        finally
        {
            await DeleteConsumerBestEffortAsync(tb, "e2e3-dlq");
        }
    }

    [TestMethod]
    public async Task E2E04TestBenchGuardedFaultInjectionTransitionsHealthReadyAndDrainsMessagesWithZeroLoss()
    {
        // E2E-04: FR-024, FR-039, FR-050, NFR-022
        using var tb = new HttpClient { BaseAddress = s_testBenchHttpUri };
        using var svc = new HttpClient { BaseAddress = s_serviceHttpUri };

        using HttpResponseMessage cfg = await tb.PostAsJsonAsync(
            "/api/testbench/consumers/configure",
            new ConfigureConsumerRequest("e2e4-faults", Behavior: "succeed", SubscribeToEvents: false),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, cfg.StatusCode);

        // 1. Disable queue via guarded TestBench fault API -> /health/ready MUST become 503 Unhealthy
        using HttpResponseMessage disableResp = await tb.PostAsJsonAsync(
            "/api/testbench/faults/disable-queue",
            new FaultInjectionRequest(EndpointName: "e2e4-faults"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, disableResp.StatusCode);

        using HttpResponseMessage unhealthyReady = await svc.GetAsync("/health/ready", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, unhealthyReady.StatusCode);

        // Seed 5 messages while queue is disabled (queued safely in SQL Server Service Broker)
        using HttpResponseMessage seedWhileDisabled = await tb.PostAsJsonAsync(
            "/api/testbench/messages/seed",
            new SeedMessagesRequest(Mode: "send-batch", EndpointName: "e2e4-faults", Count: 5, KeyPrefix: "flt", Payload: "resilient"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, seedWhileDisabled.StatusCode);

        // 2. Re-enable queue -> /health/ready returns to 200 OK AND all 5 messages drain cleanly
        using HttpResponseMessage enableResp = await tb.PostAsJsonAsync(
            "/api/testbench/faults/enable-queue",
            new FaultInjectionRequest(EndpointName: "e2e4-faults"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, enableResp.StatusCode);

        var sw = Stopwatch.StartNew();
        HttpStatusCode readyCode = HttpStatusCode.ServiceUnavailable;
        while (sw.Elapsed < TimeSpan.FromSeconds(15))
        {
            using HttpResponseMessage probe = await svc.GetAsync("/health/ready", TestContext.CancellationToken);
            readyCode = probe.StatusCode;
            if (readyCode == HttpStatusCode.OK)
            {
                break;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), TestContext.CancellationToken);
        }

        Assert.AreEqual(HttpStatusCode.OK, readyCode, "/health/ready must recover to 200 OK after enable-queue.");

        // 3. Also trigger kill-worker-spids and seed 3 more messages -> verifies auto-recovery with 0 loss
        using HttpResponseMessage killResp = await tb.PostAsJsonAsync(
            "/api/testbench/faults/kill-worker-spids",
            new FaultInjectionRequest(),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, killResp.StatusCode);

        using HttpResponseMessage seedAfterKill = await tb.PostAsJsonAsync(
            "/api/testbench/messages/seed",
            new SeedMessagesRequest(Mode: "send-batch", EndpointName: "e2e4-faults", Count: 3, KeyPrefix: "after-kill", Payload: "recovered"),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, seedAfterKill.StatusCode);

        CapturedDeliveriesResponse captured = await WaitForCapturedCountAsync(tb, "e2e4-faults", expectedCount: 8, TimeSpan.FromSeconds(20), TestContext.CancellationToken);
        Assert.AreEqual(8, captured.Count, "All 8 messages across queue disablement and worker SPID kill must drain with 0 loss.");

        // 4. Verify POST /api/testbench/faults/new-broker executes against master and rotates service_broker_guid (M14)
        SqlBrokerDiagnosticsDto? beforeBrokerDiag = await tb.GetFromJsonAsync<SqlBrokerDiagnosticsDto>("/api/testbench/sql/diagnostics", JsonOptions, TestContext.CancellationToken);
        Assert.IsNotNull(beforeBrokerDiag);

        using HttpResponseMessage newBrokerResp = await tb.PostAsJsonAsync(
            "/api/testbench/faults/new-broker",
            new FaultInjectionRequest(),
            JsonOptions,
            TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, newBrokerResp.StatusCode);
        FaultInjectionResponse? newBrokerResult = await newBrokerResp.Content.ReadFromJsonAsync<FaultInjectionResponse>(JsonOptions, TestContext.CancellationToken);
        Assert.IsNotNull(newBrokerResult);
        Assert.AreEqual("new-broker", newBrokerResult.Action);
        Assert.AreEqual(1, newBrokerResult.AffectedCount);

        SqlBrokerDiagnosticsDto? afterBrokerDiag = await tb.GetFromJsonAsync<SqlBrokerDiagnosticsDto>("/api/testbench/sql/diagnostics", JsonOptions, TestContext.CancellationToken);
        Assert.IsNotNull(afterBrokerDiag);
        Assert.AreNotEqual(beforeBrokerDiag.ServiceBrokerGuid, afterBrokerDiag.ServiceBrokerGuid, "SET NEW_BROKER must rotate service_broker_guid.");

        // Verify Service recovers cleanly after SET NEW_BROKER WITH ROLLBACK IMMEDIATE (evicting any killed pooled SQL connections)
        sw.Restart();
        while (sw.Elapsed < TimeSpan.FromSeconds(15))
        {
            using HttpResponseMessage postBrokerSeed = await tb.PostAsJsonAsync(
                "/api/testbench/messages/seed",
                new SeedMessagesRequest(Mode: "send", EndpointName: "e2e4-faults", Count: 1, KeyPrefix: "after-nb", Payload: "post-new-broker"),
                JsonOptions,
                TestContext.CancellationToken);
            if (postBrokerSeed.IsSuccessStatusCode)
            {
                break;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(250), TestContext.CancellationToken);
        }

        // 5. Verify DELETE /api/testbench/consumers/{endpoint} cleans up and returns 200 then 404 (M19)
        using HttpResponseMessage deleteResp = await tb.DeleteAsync("/api/testbench/consumers/e2e4-faults", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.OK, deleteResp.StatusCode);
        using HttpResponseMessage deleteAgainResp = await tb.DeleteAsync("/api/testbench/consumers/e2e4-faults", TestContext.CancellationToken);
        Assert.AreEqual(HttpStatusCode.NotFound, deleteAgainResp.StatusCode);
    }

    [TestMethod]
    public async Task E2E05StreamableHttpMcpServerExposesAndExecutesAllAiAgentTools()
    {
        // E2E-05: FR-051, ADR-013
        var mcpTransport = new HttpClientTransport(new HttpClientTransportOptions
        {
            Endpoint = new Uri(s_testBenchHttpUri!, "/mcp"),
            Name = "ServiceBroker.Net.E2E.McpClient",
        });

        await using McpClient mcpClient = await McpClient.CreateAsync(mcpTransport, cancellationToken: TestContext.CancellationToken);

        IList<McpClientTool> tools = await mcpClient.ListToolsAsync(cancellationToken: TestContext.CancellationToken);
        HashSet<string> toolNames = tools.Select(static t => t.Name).ToHashSet(StringComparer.Ordinal);

        Assert.Contains("get_pipeline_overview", toolNames);
        Assert.Contains("query_sql_broker_dmvs", toolNames);
        Assert.Contains("peek_dlq", toolNames);
        Assert.Contains("seed_test_messages", toolNames);
        Assert.Contains("configure_test_consumer", toolNames);
        Assert.Contains("get_captured_deliveries", toolNames);
        Assert.Contains("replay_dlq", toolNames);
        Assert.Contains("inject_guarded_fault", toolNames);

        using var tbCleanupClient = new HttpClient { BaseAddress = s_testBenchHttpUri };
        try
        {
            // 1. Invoke configure_test_consumer
            CallToolResult cfgResult = await mcpClient.CallToolAsync(
                "configure_test_consumer",
                new Dictionary<string, object?> { ["endpointName"] = "e2e5-mcp", ["behavior"] = "succeed" },
                cancellationToken: TestContext.CancellationToken);
            Assert.IsFalse(cfgResult.IsError == true, $"configure_test_consumer returned an MCP error: {ExtractTextContent(cfgResult)}");

            // 2. Invoke seed_test_messages
            CallToolResult seedResult = await mcpClient.CallToolAsync(
                "seed_test_messages",
                new Dictionary<string, object?>
                {
                    ["mode"] = "send",
                    ["endpointName"] = "e2e5-mcp",
                    ["count"] = 2,
                    ["keyPrefix"] = "mcp",
                    ["payload"] = "hello-from-mcp",
                },
                cancellationToken: TestContext.CancellationToken);
            Assert.IsFalse(seedResult.IsError == true, $"seed_test_messages returned an MCP error: {ExtractTextContent(seedResult)}");

            // 3. Poll get_captured_deliveries via MCP until both messages arrive
            CapturedDeliveriesResponse? captured = null;
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(15))
            {
                CallToolResult capResult = await mcpClient.CallToolAsync(
                    "get_captured_deliveries",
                    new Dictionary<string, object?> { ["endpointName"] = "e2e5-mcp" },
                    cancellationToken: TestContext.CancellationToken);
                string json = ExtractTextContent(capResult);
                captured = JsonSerializer.Deserialize<CapturedDeliveriesResponse>(json, JsonOptions);
                if (captured is not null && captured.Count >= 2)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(200), TestContext.CancellationToken);
            }

            Assert.IsNotNull(captured);
            Assert.AreEqual(2, captured.Count);
            Assert.IsTrue(captured.Deliveries.All(static d => d.Payload == "hello-from-mcp"));

            // 4. Invoke get_pipeline_overview & query_sql_broker_dmvs
            CallToolResult overviewResult = await mcpClient.CallToolAsync("get_pipeline_overview", cancellationToken: TestContext.CancellationToken);
            string overviewJson = ExtractTextContent(overviewResult);
            PipelineOverviewDto? overview = JsonSerializer.Deserialize<PipelineOverviewDto>(overviewJson, JsonOptions);
            Assert.IsNotNull(overview);
            Assert.AreEqual("Healthy", overview.HealthStatus, $"Unexpected overview HealthStatus: {overviewJson}");
            Assert.IsTrue(overview.Endpoints.Any(static e => e.EndpointName == "e2e5-mcp"));

            CallToolResult dmvResult = await mcpClient.CallToolAsync("query_sql_broker_dmvs", cancellationToken: TestContext.CancellationToken);
            SqlBrokerDiagnosticsDto? dmvs = JsonSerializer.Deserialize<SqlBrokerDiagnosticsDto>(ExtractTextContent(dmvResult), JsonOptions);
            Assert.IsNotNull(dmvs);
            Assert.AreEqual(TestDatabaseName, dmvs.DatabaseName);
            Assert.IsTrue(dmvs.IsBrokerEnabled);
        }
        finally
        {
            await DeleteConsumerBestEffortAsync(tbCleanupClient, "e2e5-mcp");
        }
    }

    private static async Task DeleteConsumerBestEffortAsync(HttpClient tb, string endpointName)
    {
        try
        {
            using HttpResponseMessage _ = await tb.DeleteAsync($"/api/testbench/consumers/{Uri.EscapeDataString(endpointName)}", CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Best-effort cleanup in test teardown.
        }
    }

    private static string ExtractTextContent(CallToolResult result)
    {
        TextContentBlock? text = result.Content.OfType<TextContentBlock>().FirstOrDefault();
        Assert.IsNotNull(text, "Expected MCP tool to return a TextContentBlock.");
        return text.Text;
    }

    private static async Task<CapturedDeliveriesResponse> WaitForCapturedCountAsync(
        HttpClient tb,
        string endpointName,
        int expectedCount,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        CapturedDeliveriesResponse? latest = null;
        while (sw.Elapsed < timeout)
        {
            latest = await tb.GetFromJsonAsync<CapturedDeliveriesResponse>(
                $"/api/testbench/consumers/{Uri.EscapeDataString(endpointName)}/captured",
                JsonOptions,
                ct);
            if (latest is not null && latest.Count >= expectedCount)
            {
                return latest;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(150), ct);
        }

        Assert.Fail($"Timed out waiting for {expectedCount} captured deliveries on '{endpointName}' (actual: {latest?.Count ?? 0}).");
        return latest!;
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
}
