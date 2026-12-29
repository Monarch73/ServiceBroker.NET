using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Json;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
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
using ServiceBroker.Net.Service.WebUi;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests covering Batch 4 Waves 1 &amp; 2: <see cref="ManagementApiExceptionFilter"/>,
/// RFC 7807 <see cref="ProblemDetails"/> unification in <see cref="ManagementApiEndpoints"/>,
/// JS error parsing in <see cref="MonitoringWebUiEndpoints"/>, decomposed
/// <see cref="PipelineDiagnosticsService"/> snapshot construction, <see cref="PendingDelivery"/>
/// lease concurrency, <see cref="EndpointReceiveWorker"/> batch invariants, and structural
/// regression guards for <see cref="TopologyProvisioner"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceComplexityAndManagementApiUnitTests
{
    private const string SecretLiteral = "UltraSecretP@ssw0rd!";
    private const string ValidConnectionString = "Server=localhost;Database=sb_wave2_test;Integrated Security=true;TrustServerCertificate=true;";
    private static readonly DateTimeOffset FixedNow = new(2026, 12, 19, 12, 0, 0, TimeSpan.Zero);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ManagementApiExceptionFilter_Forbidden_Returns403ProblemDetailsWithScrubbedDetail()
    {
        var filter = new ManagementApiExceptionFilter();
        DefaultEndpointFilterInvocationContext context = CreateFilterContext(new ManagementEndpointErrorMetadata("Custom title"));

        object? result = await filter.InvokeAsync(
            context,
            _ => ValueTask.FromException<object?>(new ManagementOperationForbiddenException($"Blocked Password={SecretLiteral}")));

        ProblemHttpResult problem = AssertProblemResult(result, StatusCodes.Status403Forbidden, "Operation forbidden");
        AssertSecretScrubbed(problem.ProblemDetails.Detail);
    }

    [TestMethod]
    public async Task ManagementApiExceptionFilter_ValidationAndConfigurationExceptions_Return400ProblemDetails()
    {
        var filter = new ManagementApiExceptionFilter();
        DefaultEndpointFilterInvocationContext context = CreateFilterContext();

        object? validationResult = await filter.InvokeAsync(
            context,
            _ => ValueTask.FromException<object?>(new ManagementOperationValidationException($"Bad input Secret={SecretLiteral}")));
        ProblemHttpResult validationProblem = AssertProblemResult(validationResult, StatusCodes.Status400BadRequest, "Validation failed");
        AssertSecretScrubbed(validationProblem.ProblemDetails.Detail);

        object? configResult = await filter.InvokeAsync(
            context,
            _ => ValueTask.FromException<object?>(new ServiceBrokerConfigurationException($"Invalid endpoint ApiKey={SecretLiteral}")));
        ProblemHttpResult configProblem = AssertProblemResult(configResult, StatusCodes.Status400BadRequest, "Validation failed");
        AssertSecretScrubbed(configProblem.ProblemDetails.Detail);
    }

    [TestMethod]
    public async Task ManagementApiExceptionFilter_SqlInvalidObjectName_Returns404ProblemDetails()
    {
        var filter = new ManagementApiExceptionFilter();
        DefaultEndpointFilterInvocationContext context = CreateFilterContext(new ManagementEndpointErrorMetadata("DLQ peek failed"));

        object? result = await filter.InvokeAsync(
            context,
            _ => ValueTask.FromException<object?>(new FakeSqlException(SqlErrorNumbers.InvalidObjectName, $"Invalid object name Password={SecretLiteral}")));

        ProblemHttpResult problem = AssertProblemResult(result, StatusCodes.Status404NotFound, "Resource not found");
        AssertSecretScrubbed(problem.ProblemDetails.Detail);
    }

    [TestMethod]
    public async Task ManagementApiExceptionFilter_TransientSqlError_Returns503ProblemDetailsWithEndpointTitle()
    {
        var filter = new ManagementApiExceptionFilter();
        DefaultEndpointFilterInvocationContext context = CreateFilterContext(new ManagementEndpointErrorMetadata("DLQ replay failed"));

        object? result = await filter.InvokeAsync(
            context,
            _ => ValueTask.FromException<object?>(new FakeSqlException(-2, $"Timeout expired;Password={SecretLiteral};")));

        ProblemHttpResult problem = AssertProblemResult(result, StatusCodes.Status503ServiceUnavailable, "DLQ replay failed");
        AssertSecretScrubbed(problem.ProblemDetails.Detail);
    }

    [TestMethod]
    public async Task ManagementApiExceptionFilter_BrokerUnavailableException_Returns503ProblemDetailsWithEndpointTitle()
    {
        var filter = new ManagementApiExceptionFilter();
        DefaultEndpointFilterInvocationContext pauseContext = CreateFilterContext(
            new ManagementEndpointErrorMetadata("Recurring schedule pause failed", CatchAllNonFatalAsServiceUnavailable: false));

        object? pauseResult = await filter.InvokeAsync(
            pauseContext,
            _ => ValueTask.FromException<object?>(new BrokerUnavailableException($"Waiting for SQL Password={SecretLiteral}")));

        ProblemHttpResult pauseProblem = AssertProblemResult(
            pauseResult,
            StatusCodes.Status503ServiceUnavailable,
            "Recurring schedule pause failed");
        AssertSecretScrubbed(pauseProblem.ProblemDetails.Detail);

        DefaultEndpointFilterInvocationContext lockContext = CreateFilterContext(
            new ManagementEndpointErrorMetadata("DLQ replay failed", CatchAllNonFatalAsServiceUnavailable: false));

        object? lockResult = await filter.InvokeAsync(
            lockContext,
            _ => ValueTask.FromException<object?>(new BrokerUnavailableException(
                "The exclusive subscription registration lock was not granted within 15000 ms (sp_getapplock returned -1). Try again.")));

        ProblemHttpResult lockProblem = AssertProblemResult(
            lockResult,
            StatusCodes.Status503ServiceUnavailable,
            "DLQ replay failed");
        Assert.Contains("subscription registration lock", lockProblem.ProblemDetails.Detail ?? string.Empty, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task ManagementApiExceptionFilter_NonSqlException_RespectsCatchAllMetadata()
    {
        var filter = new ManagementApiExceptionFilter();
        DefaultEndpointFilterInvocationContext catchAllContext = CreateFilterContext(
            new ManagementEndpointErrorMetadata("Diagnostics query failed", CatchAllNonFatalAsServiceUnavailable: true));

        object? result = await filter.InvokeAsync(
            catchAllContext,
            _ => ValueTask.FromException<object?>(new InvalidOperationException($"Boom Password={SecretLiteral}")));

        ProblemHttpResult problem = AssertProblemResult(result, StatusCodes.Status503ServiceUnavailable, "Diagnostics query failed");
        AssertSecretScrubbed(problem.ProblemDetails.Detail);

        DefaultEndpointFilterInvocationContext defaultContext = CreateFilterContext(
            new ManagementEndpointErrorMetadata("Topology validation failed", CatchAllNonFatalAsServiceUnavailable: false));

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            async () => await filter.InvokeAsync(
                defaultContext,
                _ => ValueTask.FromException<object?>(new InvalidOperationException("Should bubble up"))));
    }

    [TestMethod]
    public async Task ManagementApiExceptionFilter_OperationCanceledException_IsNotSwallowedWhenCatchAllEnabled()
    {
        var filter = new ManagementApiExceptionFilter();
        DefaultEndpointFilterInvocationContext context = CreateFilterContext(
            new ManagementEndpointErrorMetadata("Diagnostics query failed", CatchAllNonFatalAsServiceUnavailable: true));

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            async () => await filter.InvokeAsync(
                context,
                _ => ValueTask.FromException<object?>(new OperationCanceledException("Caller canceled"))));
    }

    [TestMethod]
    public async Task MapServiceBrokerManagementApi_ReturnsProblemDetailsAndPreservesSubscriptionNotFoundContract()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = TopologyModel.Build(new TopologyOptions
        {
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });

        var catalogStore = new FakeBrokerCatalogStore
        {
            ReadException = new InvalidOperationException($"Catalog failure Password={SecretLiteral}"),
        };
        var subscriptions = new FakeSubscriptionRegistry
        {
            DeleteResult = false,
            ListException = new FakeSqlException(SqlErrorNumbers.InvalidObjectName, $"Missing table Password={SecretLiteral}"),
        };
        var topologyProvider = new FakeTopologyStateProvider(model);
        var receiveDiagnostics = new FakeReceiveEndpointDiagnostics();
        var mutableOptions = new MutableManagementOptions(new ManagementOptions { ReadOnlyMode = false });

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSingleton(new PipelineDiagnosticsService(
            topologyProvider,
            catalogStore,
            new FakeScheduledMessageStore(),
            subscriptions,
            receiveDiagnostics,
            mutableOptions,
            new FixedTimeProvider(FixedNow)));
        builder.Services.AddSingleton(new SubscriptionManagementService(
            topologyProvider,
            subscriptions,
            mutableOptions));
        builder.Services.AddSingleton(new TopologyManagementService(
            topologyProvider,
            new StubSqlConnectionFactory(),
            new TopologyProvisioner(new StubSqlConnectionFactory()),
            Options.Create(new SqlServerTransportOptions { ConnectionString = ValidConnectionString })));

        builder.Services.AddOptions<BrokerSecurityOptions>();
        builder.Services.AddServiceBrokerManagementSecurity(ManagementAuthMode.Anonymous);

        await using WebApplication app = builder.Build();
        app.UseServiceBrokerManagementSecurity();
        app.MapServiceBrokerManagementApi();
        await app.StartAsync(ct);

        string baseAddress = app.Services.GetRequiredService<IServer>().Features
            .Get<IServerAddressesFeature>()!.Addresses.Single();
        using var http = new HttpClient { BaseAddress = new Uri(baseAddress) };

        // 1. Diagnostics overview non-fatal exception -> 503 ProblemDetails (scrubbed)
        using HttpResponseMessage overviewResp = await http.GetAsync("/api/v1/diagnostics/overview", ct);
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, overviewResp.StatusCode);
        Assert.AreEqual("application/problem+json", overviewResp.Content.Headers.ContentType?.MediaType);
        JsonElement overviewProblem = await overviewResp.Content.ReadFromJsonAsync<JsonElement>(ct);
        Assert.AreEqual("Diagnostics query failed", overviewProblem.GetProperty("title").GetString());
        AssertSecretScrubbed(overviewProblem.GetProperty("detail").GetString());

        // 2. Subscriptions list SQL 208 -> 404 ProblemDetails (scrubbed)
        using HttpResponseMessage subsListResp = await http.GetAsync("/api/v1/subscriptions", ct);
        Assert.AreEqual(HttpStatusCode.NotFound, subsListResp.StatusCode);
        Assert.AreEqual("application/problem+json", subsListResp.Content.Headers.ContentType?.MediaType);
        JsonElement subsListProblem = await subsListResp.Content.ReadFromJsonAsync<JsonElement>(ct);
        Assert.AreEqual("Resource not found", subsListProblem.GetProperty("title").GetString());
        AssertSecretScrubbed(subsListProblem.GetProperty("detail").GetString());

        // 3. Subscriptions delete not found -> unified 404 ProblemDetails with deleted = false extension
        using var notFoundRequest = new HttpRequestMessage(HttpMethod.Delete, "/api/v1/subscriptions")
        {
            Content = JsonContent.Create(new DeleteSubscriptionRequest("urn:test:order", "//servicebroker.net/v1/services/orders")),
        };
        using HttpResponseMessage notFoundResp = await http.SendAsync(notFoundRequest, ct);
        Assert.AreEqual(HttpStatusCode.NotFound, notFoundResp.StatusCode);
        Assert.AreEqual("application/problem+json", notFoundResp.Content.Headers.ContentType?.MediaType);
        JsonElement notFoundBody = await notFoundResp.Content.ReadFromJsonAsync<JsonElement>(ct);
        Assert.AreEqual(404, notFoundBody.GetProperty("status").GetInt32());
        Assert.AreEqual("Subscription not found", notFoundBody.GetProperty("title").GetString());
        Assert.Contains("urn:test:order", notFoundBody.GetProperty("detail").GetString() ?? string.Empty, StringComparison.Ordinal);
        Assert.Contains("//servicebroker.net/v1/services/orders", notFoundBody.GetProperty("detail").GetString() ?? string.Empty, StringComparison.Ordinal);
        Assert.IsFalse(notFoundBody.GetProperty("deleted").GetBoolean());

        // 4. Subscriptions delete invalid input -> 400 ProblemDetails
        using var badRequest = new HttpRequestMessage(HttpMethod.Delete, "/api/v1/subscriptions")
        {
            Content = JsonContent.Create(new DeleteSubscriptionRequest(string.Empty, string.Empty)),
        };
        using HttpResponseMessage badResp = await http.SendAsync(badRequest, ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, badResp.StatusCode);
        Assert.AreEqual("application/problem+json", badResp.Content.Headers.ContentType?.MediaType);
        JsonElement badProblem = await badResp.Content.ReadFromJsonAsync<JsonElement>(ct);
        Assert.AreEqual("Validation failed", badProblem.GetProperty("title").GetString());

        // 5. Topology script endpoint binds both grantRole and sqlProducerRole query parameters
        using HttpResponseMessage scriptResp = await http.GetAsync(
            "/api/v1/topology/script?grantRole=sb_service_runtime&sqlProducerRole=sb_sql_producer",
            ct);
        Assert.AreEqual(HttpStatusCode.OK, scriptResp.StatusCode);
        TopologyScriptResponse? scriptBody = await scriptResp.Content.ReadFromJsonAsync<TopologyScriptResponse>(ct);
        Assert.IsNotNull(scriptBody);
        Assert.AreEqual("sb_service_runtime", scriptBody.GrantRole);
        Assert.AreEqual("sb_sql_producer", scriptBody.SqlProducerRole);
        Assert.Contains("[sb_service_runtime]", scriptBody.Script, StringComparison.Ordinal);
        Assert.Contains("GRANT EXECUTE ON [sb].[sp_Send] TO [sb_sql_producer];", scriptBody.Script, StringComparison.Ordinal);
        Assert.Contains("GRANT EXECUTE ON [sb].[sp_Publish] TO [sb_sql_producer];", scriptBody.Script, StringComparison.Ordinal);

        await app.StopAsync(ct);
    }

    [TestMethod]
    public async Task MonitoringWebUiEndpoints_HtmlUsesFormatApiErrorAndHasNoLegacyDErrorFallbacks()
    {
        CancellationToken ct = TestContext.CancellationToken;
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");

        await using WebApplication app = builder.Build();
        app.MapServiceBrokerWebUi();
        await app.StartAsync(ct);

        string baseAddress = app.Services.GetRequiredService<IServer>().Features
            .Get<IServerAddressesFeature>()!.Addresses.Single();
        using var http = new HttpClient { BaseAddress = new Uri(baseAddress) };

        string html = await http.GetStringAsync("/", ct);
        Assert.Contains("function formatApiError(d, status)", html, StringComparison.Ordinal);
        Assert.Contains("d.detail || d.error || d.title", html, StringComparison.Ordinal);

        string htmlWithoutHelper = html.Replace("d.detail || d.error || d.title", string.Empty, StringComparison.Ordinal);
        Assert.DoesNotContain("d.error ||", htmlWithoutHelper, StringComparison.Ordinal);

        int callCount = html.Split("formatApiError(d, res.status)", StringSplitOptions.None).Length - 1;
        Assert.AreEqual(18, callCount, "All 18 management API error sites must call formatApiError(d, res.status).");

        await app.StopAsync(ct);
    }

    [TestMethod]
    public async Task PipelineDiagnosticsService_MergesConfiguredAndDiscoveredEndpointsAndSkipsSystemQueues()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = TopologyModel.Build(new TopologyOptions
        {
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });

        var snapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool IsReceiveEnabled, long RowCount)>(StringComparer.OrdinalIgnoreCase)
            {
                ["q_orders"] = (true, 4),
                ["q_orders_dlq"] = (true, 2),
                ["q_zeta"] = (true, 7),
                ["q_zeta_dlq"] = (true, 1),
                ["q_alpha"] = (true, 3),
                ["q_retry"] = (true, 9),
                [model.BusInitiatorQueueName] = (true, 5),
                [model.TSqlInitiatorQueueName] = (true, 17),
                ["q_reply_12345"] = (true, 11),
                ["q_orphan_dlq"] = (true, 12),
                ["external_queue"] = (true, 13),
            },
            QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["q_alpha"] = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, "alpha"),
            },
            ConversationStates: [new ConversationStateCountDto("CO", "CONVERSING", 2)],
            TransmissionErrors: []);

        var diagnostics = new PipelineDiagnosticsService(
            new FakeTopologyStateProvider(model),
            new FakeBrokerCatalogStore { Snapshot = snapshot },
            new FakeScheduledMessageStore(),
            new FakeSubscriptionRegistry(),
            new FakeReceiveEndpointDiagnostics(),
            Options.Create(new ManagementOptions()),
            new FixedTimeProvider(FixedNow));

        PipelineOverviewDto overview = await diagnostics.GetOverviewAsync(ct);

        Assert.AreEqual("Healthy", overview.HealthStatus);
        Assert.AreEqual(FixedNow, overview.GeneratedAtUtc);
        Assert.AreEqual(9, overview.RetryQueueDepth);
        Assert.AreEqual(5, overview.BusQueueDepth);
        Assert.AreEqual(17, overview.TSqlInitiatorQueueDepth);

        Assert.HasCount(3, overview.Endpoints);
        Assert.AreEqual("orders", overview.Endpoints[0].EndpointName);
        Assert.AreEqual(4, overview.Endpoints[0].QueueDepth);
        Assert.AreEqual(2, overview.Endpoints[0].DeadLetterDepth);

        Assert.AreEqual("alpha", overview.Endpoints[1].EndpointName);
        Assert.AreEqual("q_alpha", overview.Endpoints[1].QueueName);
        Assert.AreEqual(3, overview.Endpoints[1].QueueDepth);
        Assert.AreEqual(0, overview.Endpoints[1].DeadLetterDepth);

        Assert.AreEqual("zeta", overview.Endpoints[2].EndpointName);
        Assert.AreEqual("q_zeta", overview.Endpoints[2].QueueName);
        Assert.AreEqual(7, overview.Endpoints[2].QueueDepth);
        Assert.AreEqual(1, overview.Endpoints[2].DeadLetterDepth);
    }

    [TestMethod]
    public async Task PipelineDiagnosticsService_ComputesHealthyDegradedAndUnhealthyStatuses()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = TopologyModel.Build(new TopologyOptions
        {
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });

        var catalogStore = new FakeBrokerCatalogStore();
        var diagnostics = new PipelineDiagnosticsService(
            new FakeTopologyStateProvider(model),
            catalogStore,
            new FakeScheduledMessageStore(),
            new FakeSubscriptionRegistry(),
            new FakeReceiveEndpointDiagnostics(),
            Options.Create(new ManagementOptions()),
            new FixedTimeProvider(FixedNow));

        catalogStore.Snapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool, long)> { ["q_orders"] = (true, 0) },
            QueueServiceUris: new Dictionary<string, string>(),
            ConversationStates: [],
            TransmissionErrors: []);
        Assert.AreEqual("Healthy", (await diagnostics.GetOverviewAsync(ct)).HealthStatus);

        catalogStore.Snapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool, long)> { ["q_orders"] = (true, 0) },
            QueueServiceUris: new Dictionary<string, string>(),
            ConversationStates: [],
            TransmissionErrors: [new TransmissionQueueErrorDto(Guid.NewGuid(), "//svc/orders", "urn:msg", FixedNow, "timeout")]);
        Assert.AreEqual("Degraded", (await diagnostics.GetOverviewAsync(ct)).HealthStatus);

        catalogStore.Snapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: false,
            QueueStats: new Dictionary<string, (bool, long)> { ["q_orders"] = (true, 0) },
            QueueServiceUris: new Dictionary<string, string>(),
            ConversationStates: [],
            TransmissionErrors: []);
        Assert.AreEqual("Unhealthy", (await diagnostics.GetOverviewAsync(ct)).HealthStatus);

        catalogStore.Snapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool, long)> { ["q_orders"] = (false, 0) },
            QueueServiceUris: new Dictionary<string, string>(),
            ConversationStates: [],
            TransmissionErrors: []);
        Assert.AreEqual("Unhealthy", (await diagnostics.GetOverviewAsync(ct)).HealthStatus);
    }

    [TestMethod]
    public async Task PendingDelivery_WaitForSettlementAsync_ImmediateExpiry_ReturnsLeaseExpiredWithoutWaiting()
    {
        var timeProvider = new FakeTimeProvider(FixedNow);
        var delivery = new PendingDelivery(
            leaseExpiresAt: FixedNow,
            maxLeaseExpiry: FixedNow.AddMinutes(5));

        DeliverySettlement settlement = await delivery.WaitForSettlementAsync(timeProvider, TestContext.CancellationToken);

        Assert.AreEqual(SettlementKind.LeaseExpired, settlement.Kind);
        Assert.AreEqual(0, timeProvider.CreatedTimerCount);
    }

    [TestMethod]
    public async Task PendingDelivery_WaitForSettlementAsync_ConcurrentTryExtendLease_ExtendsPastInitialAndClampsToMax()
    {
        var timeProvider = new FakeTimeProvider(FixedNow);
        DateTimeOffset initialExpiry = FixedNow.AddSeconds(10);
        DateTimeOffset maxExpiry = FixedNow.AddSeconds(18);
        var delivery = new PendingDelivery(initialExpiry, maxExpiry);

        Task<DeliverySettlement> waitTask = delivery.WaitForSettlementAsync(timeProvider, TestContext.CancellationToken);
        await timeProvider.WaitForTimerCountAsync(1, TestContext.CancellationToken);

        DateTimeOffset? extended = delivery.TryExtendLease(FixedNow.AddSeconds(5), TimeSpan.FromSeconds(30));
        Assert.AreEqual(maxExpiry, extended);

        // Passing the initial 10s deadline re-checks _leaseExpiresAt and waits until the clamped 18s deadline.
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        await timeProvider.WaitForTimerCountAsync(2, TestContext.CancellationToken);
        Assert.IsFalse(waitTask.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(7));
        Assert.IsFalse(waitTask.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(1));
        DeliverySettlement settlement = await waitTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.AreEqual(SettlementKind.LeaseExpired, settlement.Kind);
    }

    [TestMethod]
    public async Task PendingDelivery_WaitForSettlementAsync_AckBeforeExpiry_WinsOverTimeoutRace()
    {
        var timeProvider = new FakeTimeProvider(FixedNow);
        var delivery = new PendingDelivery(FixedNow.AddSeconds(10), FixedNow.AddSeconds(60));

        Task<DeliverySettlement> waitTask = delivery.WaitForSettlementAsync(timeProvider, TestContext.CancellationToken);
        await timeProvider.WaitForTimerCountAsync(1, TestContext.CancellationToken);

        var ack = new DeliveryAckPayload("del-1", [], [], null);
        delivery.TrySetAck(ack);

        // Advancing time after ACK must not overwrite the winning ACK settlement.
        timeProvider.Advance(TimeSpan.FromSeconds(20));

        DeliverySettlement settlement = await waitTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.AreEqual(SettlementKind.Ack, settlement.Kind);
        Assert.AreSame(ack, settlement.Ack);
        Assert.IsNull(delivery.TryExtendLease(FixedNow.AddSeconds(1), TimeSpan.FromSeconds(10)));
    }

    [TestMethod]
    public async Task PendingDelivery_WaitForSettlementAsync_Cancellation_ReturnsAbandoned()
    {
        var timeProvider = new FakeTimeProvider(FixedNow);
        var delivery = new PendingDelivery(FixedNow.AddSeconds(30), FixedNow.AddMinutes(5));
        using var abortCts = new CancellationTokenSource();

        Task<DeliverySettlement> waitTask = delivery.WaitForSettlementAsync(timeProvider, abortCts.Token);
        await timeProvider.WaitForTimerCountAsync(1, TestContext.CancellationToken);

        await abortCts.CancelAsync();

        DeliverySettlement settlement = await waitTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.AreEqual(SettlementKind.Abandoned, settlement.Kind);
    }

    [TestMethod]
    public async Task EndpointReceiveWorker_SameBatchDuplicateEndDialogAndError_SkipsDuplicatesAndDeduplicates()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var stopCts = new CancellationTokenSource();
        Guid handle1 = Guid.CreateVersion7();
        Guid handle2 = Guid.CreateVersion7();

        ReceivedBrokerMessage[] batch =
        [
            CreateReceivedMessage(handle1, 1, ServiceBrokerSystemMessageTypes.EndDialog, []),
            CreateReceivedMessage(handle1, 2, ServiceBrokerSystemMessageTypes.Error, []),
            CreateReceivedMessage(handle1, 3, ServiceBrokerSystemMessageTypes.EndDialog, []),
            CreateReceivedMessage(handle2, 1, ServiceBrokerSystemMessageTypes.Error, "<Error xmlns=\"http://schemas.microsoft.com/SQL/ServiceBroker/Error\"><Code>1</Code><Description>boom</Description></Error>"u8.ToArray()),
            CreateReceivedMessage(handle2, 2, ServiceBrokerSystemMessageTypes.EndDialog, []),
        ];

        using WorkerTestHarness harness = new(stopCts);
        harness.Transport.EnqueueBatch(batch);

        var workerContext = new ReceiveWorkerContext(
            harness.Endpoint,
            harness.Session,
            harness.CreditWindow,
            harness.Pending,
            MaxBatchSize: 8);

        await harness.Worker.RunAsync(workerContext, stopCts.Token, ct);

        CollectionAssert.AreEqual(new[] { handle1, handle2 }, harness.Transport.EndConversationCalls);
        Assert.AreEqual(1, harness.Transaction.CommitCount);
        Assert.AreEqual(0, harness.Transaction.RollbackCount);
        Assert.AreEqual(0, harness.Session.Deliveries.Count);
        Assert.AreEqual(0, harness.PipelineState.GetReceiveBatchCount(harness.Endpoint.EndpointName));
        Assert.AreEqual(8, harness.CreditWindow.CurrentAvailable);
        Assert.AreEqual(0, harness.CreditWindow.OutstandingCount);
    }

    [TestMethod]
    public async Task EndpointReceiveWorker_PoisonMessageQuarantine_CommitsBatchAndClearsGuard()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var stopCts = new CancellationTokenSource();
        Guid handle = Guid.CreateVersion7();
        const long seq = 77;
        ReceivedBrokerMessage poisonMessage = CreateReceivedMessage(
            handle,
            seq,
            "//servicebroker.net/v1/messages/envelope",
            "{}"u8.ToArray());

        using WorkerTestHarness harness = new(stopCts, initialCredits: 4);
        int threshold = harness.PipelineState.GetPoisonRollbackThreshold(harness.Endpoint.EndpointName);
        for (int i = 0; i < threshold; i++)
        {
            harness.PoisonGuard.RecordFailure(handle, seq, isDeadlock: false, "client crash");
        }

        harness.Transport.EnqueueBatch([poisonMessage]);

        var workerContext = new ReceiveWorkerContext(
            harness.Endpoint,
            harness.Session,
            harness.CreditWindow,
            harness.Pending,
            MaxBatchSize: 4);

        await harness.Worker.RunAsync(workerContext, stopCts.Token, ct);

        Assert.AreEqual(1, harness.DialogPool.SendWithRecoveryCalls.Count);
        Assert.AreEqual(1, harness.Transaction.CommitCount);
        Assert.AreEqual(0, harness.Transaction.RollbackCount);
        Assert.AreEqual(1, harness.PipelineState.QuarantinedPoisonCount);
        Assert.AreEqual(0, harness.Session.Deliveries.Count);
        Assert.IsFalse(harness.PoisonGuard.ShouldQuarantine(handle, seq, threshold, out _, out _));
        Assert.AreEqual(4, harness.CreditWindow.CurrentAvailable);
    }

    [TestMethod]
    public async Task EndpointReceiveWorker_SlowConsumer_LogsWarningWhenElapsedReachesThreshold()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var stopCts = new CancellationTokenSource();
        Guid handle = Guid.CreateVersion7();
        ReceivedBrokerMessage message = CreateReceivedMessage(
            handle,
            1,
            "//servicebroker.net/v1/messages/envelope",
            "{}"u8.ToArray());

        var timeProvider = new FakeTimeProvider(FixedNow);
        var logger = new CapturingLogger<EndpointReceiveWorker>();
        using WorkerTestHarness harness = new(
            stopCts,
            timeProvider: timeProvider,
            logger: logger,
            slowConsumerWarningThreshold: TimeSpan.FromSeconds(5));

        harness.Session.OnSendDelivery = delivery =>
        {
            timeProvider.Advance(TimeSpan.FromSeconds(5));
            Assert.IsTrue(harness.Pending.TryGetValue(delivery.DeliveryId, out PendingDelivery? pending));
            pending.TrySetAck(new DeliveryAckPayload(delivery.DeliveryId, [], [], null));
        };
        harness.Transport.EnqueueBatch([message]);

        var workerContext = new ReceiveWorkerContext(
            harness.Endpoint,
            harness.Session,
            harness.CreditWindow,
            harness.Pending,
            MaxBatchSize: 2);

        await harness.Worker.RunAsync(workerContext, stopCts.Token, ct);

        List<CapturedLogEntry> warnings = logger.Entries
            .Where(static e => e.Level == LogLevel.Warning && e.EventId.Id == ServiceBrokerLogEventIds.SlowConsumerDetected)
            .ToList();
        Assert.HasCount(1, warnings);
        Assert.AreEqual(1, harness.Transaction.CommitCount);
        Assert.AreEqual(0, harness.Pending.Count);
    }

    [TestMethod]
    public async Task EndpointReceiveWorker_EmptyAndSystemOnlyBatches_ReturnAllUnusedCredits()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var stopCts = new CancellationTokenSource();
        Guid handle = Guid.CreateVersion7();

        using WorkerTestHarness harness = new(stopCts, initialCredits: 4);
        harness.Transport.EnqueueBatch([]);
        harness.Transport.EnqueueBatch(
        [
            CreateReceivedMessage(handle, 1, ServiceBrokerSystemMessageTypes.EndDialog, []),
            CreateReceivedMessage(Guid.CreateVersion7(), 1, ServiceBrokerSystemMessageTypes.DialogTimer, []),
        ]);

        var workerContext = new ReceiveWorkerContext(
            harness.Endpoint,
            harness.Session,
            harness.CreditWindow,
            harness.Pending,
            MaxBatchSize: 4);

        await harness.Worker.RunAsync(workerContext, stopCts.Token, ct);

        Assert.AreEqual(2, harness.Transaction.CommitCount);
        Assert.AreEqual(0, harness.Transaction.RollbackCount);
        Assert.AreEqual(0, harness.PipelineState.GetReceiveBatchCount(harness.Endpoint.EndpointName));
        Assert.AreEqual(4, harness.CreditWindow.CurrentAvailable);
        Assert.AreEqual(0, harness.CreditWindow.OutstandingCount);
    }

    [TestMethod]
    public void StructuralRegression_ManagementApiPendingDeliveryAndTopologyProvisionerInvariantsHold()
    {
        string repoRoot = FindRepositoryRoot();

        string managementSource = File.ReadAllText(
            Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Management", "ManagementApiEndpoints.cs"));
        Assert.DoesNotContain("new { error =", managementSource, StringComparison.Ordinal);
        Assert.Contains("AddEndpointFilter(new ManagementApiExceptionFilter())", managementSource, StringComparison.Ordinal);

        string pendingDeliverySource = File.ReadAllText(
            Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Broker", "PendingDelivery.cs"));
        Assert.Contains("private bool TryGetRemainingLeaseOrExpire(", pendingDeliverySource, StringComparison.Ordinal);
        int lockCount = pendingDeliverySource.Split("lock (_leaseLock)", StringSplitOptions.None).Length - 1;
        Assert.AreEqual(2, lockCount, "PendingDelivery must have exactly 2 lock (_leaseLock) blocks (TryExtendLease + TryGetRemainingLeaseOrExpire).");

        string topologySource = File.ReadAllText(
            Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Topology", "TopologyProvisioner.cs"));
        Assert.Contains("private const int MaxIdentifierLength = 128;", topologySource, StringComparison.Ordinal);
        Assert.Contains("private const int MaxLockResourceLength = 255;", topologySource, StringComparison.Ordinal);
        Assert.Contains("private const int MaxUriParameterLength = 256;", topologySource, StringComparison.Ordinal);
        Assert.Contains("private const int MaxDescriptionLength = 256;", topologySource, StringComparison.Ordinal);
        Assert.Contains("private const int MaxLibraryVersionLength = 64;", topologySource, StringComparison.Ordinal);
        Assert.Contains("private const string TableExistsSql =", topologySource, StringComparison.Ordinal);
        int tableExistsRefCount = topologySource.Split("TableExistsSql", StringSplitOptions.None).Length - 1;
        Assert.AreEqual(3, tableExistsRefCount, "TableExistsSql must be declared once and shared by ValidateMetadataTablesAsync and VerifyExistingSchemaCompatibilityAsync.");
    }

    private static DefaultEndpointFilterInvocationContext CreateFilterContext(ManagementEndpointErrorMetadata? metadata = null)
    {
        var httpContext = new DefaultHttpContext();
        EndpointMetadataCollection metadataCollection = metadata is null
            ? EndpointMetadataCollection.Empty
            : new EndpointMetadataCollection(metadata);
        httpContext.SetEndpoint(new Endpoint(_ => Task.CompletedTask, metadataCollection, "test"));
        return new DefaultEndpointFilterInvocationContext(httpContext);
    }

    private static ProblemHttpResult AssertProblemResult(object? result, int expectedStatus, string expectedTitle)
    {
        Assert.IsInstanceOfType<ProblemHttpResult>(result);
        var problem = (ProblemHttpResult)result;
        Assert.AreEqual(expectedStatus, problem.StatusCode);
        Assert.AreEqual(expectedTitle, problem.ProblemDetails.Title);
        return problem;
    }

    private static void AssertSecretScrubbed(string? detail)
    {
        Assert.IsNotNull(detail);
        Assert.DoesNotContain(SecretLiteral, detail, StringComparison.Ordinal);
        Assert.Contains(SensitiveDataRedactor.RedactedPlaceholder, detail, StringComparison.Ordinal);
    }

    private static ReceivedBrokerMessage CreateReceivedMessage(
        Guid conversationHandle,
        long sequenceNumber,
        string messageTypeName,
        byte[] messageBody) =>
        new(
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: conversationHandle,
            MessageSequenceNumber: sequenceNumber,
            MessageTypeName: messageTypeName,
            MessageBody: messageBody,
            ServiceName: "//servicebroker.net/services/orders",
            ContractName: "//servicebroker.net/v1/contracts/messaging",
            QueuingOrder: sequenceNumber);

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

    private sealed record CapturedLogEntry(LogLevel Level, EventId EventId, string Message);

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<CapturedLogEntry> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue(new CapturedLogEntry(logLevel, eventId, formatter(state, exception)));
    }

    private sealed class FakeSqlException(int sqlErrorNumber, string message) : Exception(message), ISqlErrorCodeProvider
    {
        public int SqlErrorNumber { get; } = sqlErrorNumber;
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed class FakeTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private readonly Lock _lock = new();
        private readonly List<FakeTimer> _timers = [];
        private readonly List<(int TargetCount, TaskCompletionSource Tcs)> _timerWaiters = [];
        private DateTimeOffset _utcNow = startUtc;
        private int _createdTimerCount;

        public int CreatedTimerCount
        {
            get
            {
                lock (_lock)
                {
                    return _createdTimerCount;
                }
            }
        }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => GetUtcNow().UtcTicks;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_lock)
            {
                return _utcNow;
            }
        }

        public Task WaitForTimerCountAsync(int targetCount, CancellationToken cancellationToken)
        {
            lock (_lock)
            {
                if (_createdTimerCount >= targetCount)
                {
                    return Task.CompletedTask;
                }

                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _timerWaiters.Add((targetCount, tcs));
                return tcs.Task.WaitAsync(cancellationToken);
            }
        }

        public void Advance(TimeSpan delta)
        {
            List<FakeTimer> toFire;
            lock (_lock)
            {
                _utcNow = _utcNow.Add(delta);
                toFire = _timers.Where(t => t.DueAt.HasValue && t.DueAt.Value <= _utcNow).ToList();
                foreach (FakeTimer timer in toFire)
                {
                    timer.ClearSchedule();
                }
            }

            foreach (FakeTimer timer in toFire)
            {
                timer.Invoke();
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            List<TaskCompletionSource>? completedWaiters = null;
            var timer = new FakeTimer(this, callback, state);
            lock (_lock)
            {
                _timers.Add(timer);
                _createdTimerCount++;
                for (int i = _timerWaiters.Count - 1; i >= 0; i--)
                {
                    if (_createdTimerCount >= _timerWaiters[i].TargetCount)
                    {
                        completedWaiters ??= [];
                        completedWaiters.Add(_timerWaiters[i].Tcs);
                        _timerWaiters.RemoveAt(i);
                    }
                }
            }

            timer.Change(dueTime, period);

            if (completedWaiters is not null)
            {
                foreach (TaskCompletionSource waiter in completedWaiters)
                {
                    waiter.TrySetResult();
                }
            }

            return timer;
        }

        private void RemoveTimer(FakeTimer timer)
        {
            lock (_lock)
            {
                _timers.Remove(timer);
            }
        }

        private sealed class FakeTimer(FakeTimeProvider owner, TimerCallback callback, object? state) : ITimer
        {
            private bool _disposed;

            public DateTimeOffset? DueAt { get; private set; }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner._lock)
                {
                    if (_disposed)
                    {
                        return false;
                    }

                    DueAt = dueTime == Timeout.InfiniteTimeSpan ? null : owner._utcNow.Add(dueTime);
                    return true;
                }
            }

            public void ClearSchedule() => DueAt = null;

            public void Invoke() => callback(state);

            public void Dispose()
            {
                lock (owner._lock)
                {
                    _disposed = true;
                    DueAt = null;
                }

                owner.RemoveTimer(this);
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class WorkerTestHarness : IDisposable
    {
        public WorkerTestHarness(
            CancellationTokenSource stopCts,
            TimeProvider? timeProvider = null,
            ILogger<EndpointReceiveWorker>? logger = null,
            TimeSpan? slowConsumerWarningThreshold = null,
            int initialCredits = 8)
        {
            var options = new SqlServerTransportOptions
            {
                ConnectionString = ValidConnectionString,
                DeliveryLeaseTimeout = TimeSpan.FromSeconds(30),
                MaxDeliveryLeaseDuration = TimeSpan.FromMinutes(2),
                SlowConsumerWarningThreshold = slowConsumerWarningThreshold ?? TimeSpan.Zero,
                Endpoints = { new EndpointTopologyDefinition("orders") },
            };

            TopologyModel model = TopologyModel.Build(options.ToTopologyOptions());
            Endpoint = model.Endpoints.Single(static e => e.EndpointName == "orders");
            IOptions<SqlServerTransportOptions> wrappedOptions = Options.Create(options);
            var topologyProvider = new FakeTopologyStateProvider(model);
            Transaction = new StubBrokerTransactionContext();
            var txFactory = new StubBrokerTransactionFactory(Transaction);
            Transport = new StubServiceBrokerTransport(stopCts);
            var serializer = new SystemTextJsonMessageSerializer();
            DialogPool = new StubDialogPool();
            PoisonGuard = new PoisonMessageGuard();
            PipelineState = new ReceivePipelineState(wrappedOptions);
            Session = new StubConsumeDeliverySession();
            CreditWindow = new CreditWindow(initialCredits);
            Pending = new ConcurrentDictionary<string, PendingDelivery>(StringComparer.Ordinal);

            var systemHandler = new ServiceBrokerSystemMessageHandler(Transport);
            var settlementProcessor = new MessageSettlementProcessor(
                topologyProvider,
                Transport,
                new StubBrokerMessageDispatcher(),
                new StubScheduledMessageService(),
                wrappedOptions,
                serializer,
                new DeadLetterRouter(DialogPool),
                new DelayedRetryScheduler(new StubDelayedRetryStore(), Transport, serializer),
                PoisonGuard,
                PipelineState,
                new BrokerAuthorizer(new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions())), NullLogger<BrokerAuthorizer>.Instance),
                NullLogger<MessageSettlementProcessor>.Instance,
                timeProvider);

            Worker = new EndpointReceiveWorker(
                topologyProvider,
                txFactory,
                Transport,
                wrappedOptions,
                serializer,
                systemHandler,
                PoisonGuard,
                settlementProcessor,
                PipelineState,
                logger,
                timeProvider);
        }

        public EndpointTopologyModel Endpoint { get; }
        public StubBrokerTransactionContext Transaction { get; }
        public StubServiceBrokerTransport Transport { get; }
        public StubDialogPool DialogPool { get; }
        public PoisonMessageGuard PoisonGuard { get; }
        public ReceivePipelineState PipelineState { get; }
        public StubConsumeDeliverySession Session { get; }
        public CreditWindow CreditWindow { get; }
        public ConcurrentDictionary<string, PendingDelivery> Pending { get; }
        public EndpointReceiveWorker Worker { get; }

        public void Dispose()
        {
            CreditWindow.Dispose();
            Session.Dispose();
            PipelineState.Dispose();
        }
    }

    private sealed class StubConsumeDeliverySession : IConsumeDeliverySession
    {
        public ConsumeSessionInit Init { get; } = new("orders", InitialCredits: 8, ReceiveBatchSize: 8, ClientInstanceId: "ut-client", ApplicationName: "ut");
        public List<DeliveredBrokerMessage> Deliveries { get; } = [];
        public Action<DeliveredBrokerMessage>? OnSendDelivery { get; set; }

        public async IAsyncEnumerable<ConsumeClientEvent> ReadClientEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.CompletedTask.ConfigureAwait(false);
            yield break;
        }

        public Task SendDeliveryAsync(DeliveredBrokerMessage delivery, CancellationToken cancellationToken)
        {
            Deliveries.Add(delivery);
            OnSendDelivery?.Invoke(delivery);
            return Task.CompletedTask;
        }

        public Task SendLeaseExtendedAsync(string deliveryId, DateTimeOffset newLeaseExpiresAt, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task TrySendDrainingAsync(string reason, CancellationToken cancellationToken) => Task.CompletedTask;
        public void Dispose() { }
    }

    private sealed class StubBrokerTransactionFactory(StubBrokerTransactionContext transaction) : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerConnectionSession>(new StubBrokerConnectionSession(transaction));

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(transaction);

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(transaction);

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            action(transaction, cancellationToken);

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            action(transaction, cancellationToken);
    }

    private sealed class StubBrokerConnectionSession(StubBrokerTransactionContext transaction) : IBrokerConnectionSession
    {
        public bool IsOpen => true;
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(transaction);
        public void ClearPoolOnTransientError(Exception exception) { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubBrokerTransactionContext : IBrokerTransactionContext
    {
        public int CommitCount { get; private set; }
        public int RollbackCount { get; private set; }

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

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubBrokerMessageDispatcher : IBrokerMessageDispatcher
    {
        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
    }

    private sealed class StubServiceBrokerTransport(CancellationTokenSource stopCts) : IServiceBrokerTransport
    {
        private readonly Queue<IReadOnlyList<ReceivedBrokerMessage>> _batches = new();

        public List<Guid> EndConversationCalls { get; } = [];

        public void EnqueueBatch(IReadOnlyList<ReceivedBrokerMessage> batch) => _batches.Enqueue(batch);

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.CreateVersion7());

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default)
        {
            if (_batches.TryDequeue(out IReadOnlyList<ReceivedBrokerMessage>? batch))
            {
                if (_batches.Count == 0)
                {
                    stopCts.Cancel();
                }

                return Task.FromResult(batch);
            }

            stopCts.Cancel();
            return Task.FromCanceled<IReadOnlyList<ReceivedBrokerMessage>>(stopCts.Token);
        }

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default)
        {
            EndConversationCalls.Add(conversationHandle);
            return Task.CompletedTask;
        }

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class StubDialogPool : IDialogPool
    {
        public List<(string TargetServiceUri, ReadOnlyMemory<byte> MessageBody)> SendWithRecoveryCalls { get; } = [];
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;

        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new CachedDialogSlot(Guid.CreateVersion7(), FixedNow, FixedNow.AddMinutes(5), 0));

        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new CachedDialogSlot(Guid.CreateVersion7(), FixedNow, FixedNow.AddMinutes(5), 0));

        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            SendWithRecoveryCalls.Add((targetServiceUri, messageBody));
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

    private sealed class StubDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.FromResult<DelayedRetryEntry?>(null);
    }

    private sealed class MutableManagementOptions(ManagementOptions value) : IOptions<ManagementOptions>
    {
        public ManagementOptions Value { get; } = value;
    }

    private sealed class FakeTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "test-instance";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) => throw new NotSupportedException();
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class StubSqlConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<Microsoft.Data.SqlClient.SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public string DescribeTarget() => "sql-test/db-test";
    }

    private sealed class FakeBrokerCatalogStore : IBrokerCatalogStore
    {
        public string TargetDescription => "test-sql/sb_db";
        public Exception? ReadException { get; set; }
        public BrokerDiagnosticsCatalogSnapshot Snapshot { get; set; } = new(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool, long)>(),
            QueueServiceUris: new Dictionary<string, string>(),
            ConversationStates: [],
            TransmissionErrors: []);

        public BrokerReadinessCatalogSnapshot ReadinessSnapshot { get; set; } = new(
            IsBrokerEnabled: true,
            QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase),
            TransmissionQueueStats: (0, 0),
            DeadLetterQueueDepth: 0);

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(
            string schemaName,
            int maxTransmissionQueueErrors,
            CancellationToken cancellationToken = default) =>
            ReadException is not null
                ? Task.FromException<BrokerDiagnosticsCatalogSnapshot>(ReadException)
                : Task.FromResult(Snapshot);

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(
            string schemaName,
            bool checkTransmissionQueue,
            bool checkDeadLetterDepth,
            CancellationToken cancellationToken = default) =>
            ReadException is not null
                ? Task.FromException<BrokerReadinessCatalogSnapshot>(ReadException)
                : Task.FromResult(ReadinessSnapshot);
    }

    private sealed class FakeSubscriptionRegistry : ISubscriptionRegistry
    {
        public bool DeleteResult { get; set; }
        public Exception? ListException { get; set; }

        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }

        public Task UpsertSubscriptionBindingsAsync(
            string schemaName,
            string subscriberServiceUri,
            string endpointName,
            IReadOnlyList<SubscriptionBinding> bindings,
            CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
            string schemaName,
            IReadOnlyList<string> messageTypes,
            Func<MessageRoutingContext> getRoutingContext,
            CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<string>>([]);

        public void InvalidateCache()
        {
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
            string schemaName,
            CancellationToken cancellationToken = default) =>
            ListException is not null
                ? Task.FromException<IReadOnlyList<SubscriptionDto>>(ListException)
                : Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);

        public Task<bool> DeleteSubscriptionAsync(
            string schemaName,
            string messageType,
            string subscriberService,
            string? bindingKey = null,
            CancellationToken cancellationToken = default) => Task.FromResult(DeleteResult);

        public Task<int> DeleteSubscriptionsForServiceAsync(
            string schemaName,
            string subscriberService,
            CancellationToken cancellationToken = default) => Task.FromResult(0);
    }

    private sealed class FakeReceiveEndpointDiagnostics : IReceiveEndpointDiagnostics
    {
        public long ActiveStreamCount => 1;
        public long ActiveSqlWorkerCount => 2;
        public long LeaseExtensionCount => 0;
        public long LeaseExpirationCount => 0;
        public long QuarantinedPoisonCount => 0;
        public long QueueDisabledDetectionCount => 0;
        public long TotalSqlReceiveRoundTrips => 0;
        public long GetReceiveBatchCount(string endpointName) => 3;
        public bool IsQueueDisabled(string endpointName) => false;
        public IReadOnlyList<string> GetDisabledEndpoints() => [];
        public IReadOnlyList<ConnectedClientStreamDto> GetConnectedClients() => [];
    }

    private sealed class FakeScheduledMessageStore : IScheduledMessageStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, Guid conversationHandle, ScheduledMessageOperationKind operationKind, string? targetEndpoint, string? partitionKey, IReadOnlyList<string>? messageTypes, ReadOnlyMemory<byte> envelopeJsonUtf8, DateTime scheduledEnqueueTimeUtc, DateTime createdAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, bool deleteOnCompletion, DateTime dispatchedAtUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<ScheduledMessageEntry?>(null);

        public Task<Guid?> CancelAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, bool deleteOnCompletion, CancellationToken cancellationToken = default) =>
            Task.FromResult<Guid?>(null);

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(0L);
        public Task MarkFailedAsync(IBrokerTransactionContext transaction, string schemaName, ScheduledMessageEntry entry, DateTime failedAtUtc, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ScheduledMessageRecord>> ListFailedAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);
        public Task<long> CountFailedAsync(string schemaName, CancellationToken cancellationToken = default) => Task.FromResult(0L);
        public Task<bool> DeleteFailedAsync(string schemaName, Guid tokenId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class StubScheduledMessageService : IScheduledMessageService
    {
        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            Task.FromResult(new ScheduledMessageResult(command.TokenId, Guid.Empty, command.ScheduledEnqueueTimeUtc, DispatchedImmediately: false));

        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            Task.FromResult(new ScheduledMessageResult(command.TokenId, Guid.Empty, command.ScheduledEnqueueTimeUtc, DispatchedImmediately: false));

        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);
    }
}
