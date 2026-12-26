using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// HTTP-level unit tests for <c>GET /api/v1/scheduled</c>, <c>DELETE /api/v1/scheduled/{tokenId}</c>,
/// and <c>GET /api/v1/diagnostics/overview</c> scheduled pipeline metrics.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ScheduledMessageManagementTests
{
    private const string OrdersEndpoint = "orders";
    private const string SensitiveHeaderValue = "Bearer super-secret-jwt-value";
    private static readonly DateTimeOffset FixedNow = new(2026, 12, 20, 12, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task GetScheduled_UsesDefaultAndClampedMaxCount_AndRedactsUnlessInspectionEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryScheduledStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedMessages(store, serializer, count: 6);

        var mgmtOptions = new ManagementOptions
        {
            DefaultScheduledPeekCount = 3,
            MaxScheduledPeekCount = 4,
            EnablePayloadInspection = false,
            ReadOnlyMode = false,
        };

        await using TestManagementApp app = await TestManagementApp.StartAsync(store, serializer, mgmtOptions, ct);

        // 1. Omitted maxCount uses DefaultScheduledPeekCount (3) and redacts payload & sensitive headers.
        ScheduledMessagesResponse? defaultResp = await app.Http.GetFromJsonAsync<ScheduledMessagesResponse>(
            "/api/v1/scheduled",
            JsonOptions,
            ct);
        Assert.IsNotNull(defaultResp);
        Assert.IsFalse(defaultResp.PayloadInspectionEnabled);
        Assert.AreEqual(3, defaultResp.Count);
        Assert.AreEqual(6, defaultResp.TotalPendingCount);
        Assert.HasCount(3, defaultResp.Messages);
        foreach (ScheduledMessageDto msg in defaultResp.Messages)
        {
            Assert.IsTrue(msg.PayloadRedacted);
            Assert.IsNull(msg.Payload);
            Assert.IsNotNull(msg.Headers);
            Assert.AreEqual("[REDACTED]", msg.Headers["Authorization"]);
            Assert.AreEqual("[REDACTED]", msg.Headers["x-api-key"]);
            Assert.AreEqual("trace-ok", msg.Headers["x-trace"]);
        }

        // Verify raw JSON never leaks the sensitive value when inspection is disabled.
        string rawJson = await app.Http.GetStringAsync("/api/v1/scheduled", ct);
        Assert.DoesNotContain(SensitiveHeaderValue, rawJson, StringComparison.Ordinal);
        Assert.DoesNotContain("secret-order-", rawJson, StringComparison.Ordinal);

        // 2. Non-positive maxCount clamps to 1.
        ScheduledMessagesResponse? clampedLow = await app.Http.GetFromJsonAsync<ScheduledMessagesResponse>(
            "/api/v1/scheduled?maxCount=-5",
            JsonOptions,
            ct);
        Assert.IsNotNull(clampedLow);
        Assert.AreEqual(1, clampedLow.Count);
        Assert.AreEqual(6, clampedLow.TotalPendingCount);

        ScheduledMessagesResponse? clampedZero = await app.Http.GetFromJsonAsync<ScheduledMessagesResponse>(
            "/api/v1/scheduled?maxCount=0",
            JsonOptions,
            ct);
        Assert.IsNotNull(clampedZero);
        Assert.AreEqual(1, clampedZero.Count);

        // 3. Oversized maxCount clamps to MaxScheduledPeekCount (4).
        ScheduledMessagesResponse? clampedHigh = await app.Http.GetFromJsonAsync<ScheduledMessagesResponse>(
            "/api/v1/scheduled?maxCount=9999",
            JsonOptions,
            ct);
        Assert.IsNotNull(clampedHigh);
        Assert.AreEqual(4, clampedHigh.Count);
        Assert.AreEqual(6, clampedHigh.TotalPendingCount);

        // 4. EnablePayloadInspection == true exposes payload and original headers.
        var inspectionOptions = new ManagementOptions
        {
            DefaultScheduledPeekCount = 3,
            MaxScheduledPeekCount = 4,
            EnablePayloadInspection = true,
            ReadOnlyMode = false,
        };
        await using TestManagementApp inspectedApp = await TestManagementApp.StartAsync(store, serializer, inspectionOptions, ct);
        ScheduledMessagesResponse? inspected = await inspectedApp.Http.GetFromJsonAsync<ScheduledMessagesResponse>(
            "/api/v1/scheduled?maxCount=2",
            JsonOptions,
            ct);
        Assert.IsNotNull(inspected);
        Assert.IsTrue(inspected.PayloadInspectionEnabled);
        Assert.AreEqual(2, inspected.Count);
        Assert.AreEqual(6, inspected.TotalPendingCount);
        Assert.IsFalse(inspected.Messages[0].PayloadRedacted);
        Assert.IsNotNull(inspected.Messages[0].Payload);
        Assert.AreEqual("secret-order-0", inspected.Messages[0].Payload!.Value.GetProperty("orderId").GetString());
        // ManagementHeaderSanitizer exposes non-secret sensitive-named headers when inspection is enabled,
        // while still scrubbing credential literals such as Bearer tokens via SensitiveDataRedactor.
        Assert.AreEqual("Bearer [REDACTED]", inspected.Messages[0].Headers!["Authorization"]);
        Assert.AreEqual("plain-key-123", inspected.Messages[0].Headers!["x-api-key"]);
        Assert.AreEqual("trace-ok", inspected.Messages[0].Headers!["x-trace"]);
    }

    [TestMethod]
    public async Task DeleteScheduled_EnforcesReadOnlyModeValidatesGuidAndReturns200Or404ProblemDetails()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryScheduledStore();
        var serializer = new SystemTextJsonMessageSerializer();
        Guid pendingToken = SeedMessages(store, serializer, count: 1)[0];

        // 1. ReadOnlyMode == true returns 403 Forbidden ProblemDetails.
        var readOnlyOptions = new ManagementOptions { ReadOnlyMode = true };
        await using (TestManagementApp readOnlyApp = await TestManagementApp.StartAsync(store, serializer, readOnlyOptions, ct))
        {
            using HttpResponseMessage forbiddenResp = await readOnlyApp.Http.DeleteAsync(
                $"/api/v1/scheduled/{pendingToken:D}",
                ct);
            Assert.AreEqual(HttpStatusCode.Forbidden, forbiddenResp.StatusCode);
            Assert.AreEqual("application/problem+json", forbiddenResp.Content.Headers.ContentType?.MediaType);
            Assert.HasCount(1, store.Records);
        }

        // 2. Writable mode validates GUID, cancels once (200), and returns 404 ProblemDetails on subsequent/unknown tokens.
        var writableOptions = new ManagementOptions { ReadOnlyMode = false };
        await using TestManagementApp app = await TestManagementApp.StartAsync(store, serializer, writableOptions, ct);

        using HttpResponseMessage malformedResp = await app.Http.DeleteAsync("/api/v1/scheduled/not-a-guid", ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, malformedResp.StatusCode);
        Assert.AreEqual("application/problem+json", malformedResp.Content.Headers.ContentType?.MediaType);

        using HttpResponseMessage emptyGuidResp = await app.Http.DeleteAsync($"/api/v1/scheduled/{Guid.Empty:D}", ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, emptyGuidResp.StatusCode);
        Assert.AreEqual("application/problem+json", emptyGuidResp.Content.Headers.ContentType?.MediaType);

        using HttpResponseMessage okResp = await app.Http.DeleteAsync($"/api/v1/scheduled/{pendingToken:D}", ct);
        Assert.AreEqual(HttpStatusCode.OK, okResp.StatusCode);
        CancelScheduledMessageResponse? cancelResult = await okResp.Content.ReadFromJsonAsync<CancelScheduledMessageResponse>(
            JsonOptions,
            ct);
        Assert.IsNotNull(cancelResult);
        Assert.AreEqual(pendingToken, cancelResult.TokenId);
        Assert.IsTrue(cancelResult.Cancelled);

        // Already cancelled/dispatched token returns 404 ProblemDetails with cancelled == false.
        using HttpResponseMessage repeatResp = await app.Http.DeleteAsync($"/api/v1/scheduled/{pendingToken:D}", ct);
        Assert.AreEqual(HttpStatusCode.NotFound, repeatResp.StatusCode);
        Assert.AreEqual("application/problem+json", repeatResp.Content.Headers.ContentType?.MediaType);
        JsonElement repeatProblem = await repeatResp.Content.ReadFromJsonAsync<JsonElement>(JsonOptions, ct);
        Assert.AreEqual(404, repeatProblem.GetProperty("status").GetInt32());
        Assert.IsFalse(repeatProblem.GetProperty("cancelled").GetBoolean());
        Assert.AreEqual(pendingToken, repeatProblem.GetProperty("tokenId").GetGuid());

        // Unknown token returns 404 ProblemDetails with cancelled == false.
        Guid unknownToken = Guid.CreateVersion7();
        using HttpResponseMessage unknownResp = await app.Http.DeleteAsync($"/api/v1/scheduled/{unknownToken:D}", ct);
        Assert.AreEqual(HttpStatusCode.NotFound, unknownResp.StatusCode);
        Assert.AreEqual("application/problem+json", unknownResp.Content.Headers.ContentType?.MediaType);
        JsonElement unknownProblem = await unknownResp.Content.ReadFromJsonAsync<JsonElement>(JsonOptions, ct);
        Assert.AreEqual(404, unknownProblem.GetProperty("status").GetInt32());
        Assert.IsFalse(unknownProblem.GetProperty("cancelled").GetBoolean());
        Assert.AreEqual(unknownToken, unknownProblem.GetProperty("tokenId").GetGuid());
    }

    [TestMethod]
    public async Task DiagnosticsOverview_ExcludesSchedulerQueueAndPopulatesPositionalCounts()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryScheduledStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedMessages(store, serializer, count: 4);

        await using TestManagementApp app = await TestManagementApp.StartAsync(
            store,
            serializer,
            new ManagementOptions(),
            ct,
            schedulerQueueDepth: 9,
            busQueueDepth: 2);

        PipelineOverviewDto? overview = await app.Http.GetFromJsonAsync<PipelineOverviewDto>(
            "/api/v1/diagnostics/overview",
            JsonOptions,
            ct);
        Assert.IsNotNull(overview);
        Assert.AreEqual(2L, overview.BusQueueDepth);
        Assert.AreEqual(9L, overview.SchedulerQueueDepth);
        Assert.AreEqual(4L, overview.PendingScheduledMessageCount);
        Assert.HasCount(1, overview.Endpoints);
        Assert.AreEqual(OrdersEndpoint, overview.Endpoints[0].EndpointName);
        Assert.IsFalse(overview.Endpoints.Any(static e => string.Equals(e.QueueName, "q_scheduler", StringComparison.OrdinalIgnoreCase)));

        // Verify positional primary constructor parameter ordering directly.
        string[] ctorParamNames = typeof(PipelineOverviewDto)
            .GetConstructors()
            .Single()
            .GetParameters()
            .Select(static p => p.Name ?? string.Empty)
            .ToArray();
        int busIndex = Array.IndexOf(ctorParamNames, nameof(PipelineOverviewDto.BusQueueDepth));
        Assert.IsGreaterThanOrEqualTo(0, busIndex);
        Assert.AreEqual(nameof(PipelineOverviewDto.SchedulerQueueDepth), ctorParamNames[busIndex + 1]);
        Assert.AreEqual(nameof(PipelineOverviewDto.PendingScheduledMessageCount), ctorParamNames[busIndex + 2]);
    }

    private static List<Guid> SeedMessages(InMemoryScheduledStore store, SystemTextJsonMessageSerializer serializer, int count)
    {
        var tokenIds = new List<Guid>(count);
        for (int i = 0; i < count; i++)
        {
            Guid tokenId = Guid.CreateVersion7();
            tokenIds.Add(tokenId);
            using JsonDocument doc = JsonDocument.Parse($$"""{"orderId":"secret-order-{{i}}"}""");
            var envelope = new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = Guid.CreateVersion7(),
                MessageType = "urn:message:mgmt:order:v1",
                MessageTypes = ["urn:message:mgmt:order:v1"],
                SchemaVersion = 1,
                SentAt = FixedNow,
                SourceService = "//servicebroker.net/services/broker/bus",
                ContentType = serializer.ContentType,
                Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Authorization"] = SensitiveHeaderValue,
                    ["x-api-key"] = "plain-key-123",
                    ["x-trace"] = "trace-ok",
                },
                Payload = doc.RootElement.Clone(),
            };

            store.Records.Add(new ScheduledMessageRecord(
                TokenId: tokenId,
                ConversationHandle: Guid.CreateVersion7(),
                OperationKind: ScheduledMessageOperationKind.Send,
                TargetEndpoint: OrdersEndpoint,
                PartitionKey: null,
                MessageTypes: [],
                EnvelopeJsonUtf8: serializer.SerializeEnvelope(envelope),
                ScheduledEnqueueTimeUtc: FixedNow.AddMinutes(i + 1),
                Status: ScheduledMessageStatus.Pending,
                CreatedAtUtc: FixedNow,
                DispatchedAtUtc: null));
        }

        return tokenIds;
    }

    private sealed class TestManagementApp : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private TestManagementApp(WebApplication app, HttpClient http)
        {
            _app = app;
            Http = http;
        }

        public HttpClient Http { get; }

        public static async Task<TestManagementApp> StartAsync(
            InMemoryScheduledStore store,
            SystemTextJsonMessageSerializer serializer,
            ManagementOptions managementOptions,
            CancellationToken ct,
            long schedulerQueueDepth = 0,
            long busQueueDepth = 0)
        {
            TopologyModel model = TopologyModel.Build(new TopologyOptions
            {
                SchemaName = "sb",
                Endpoints = { new EndpointTopologyDefinition(OrdersEndpoint) },
            });
            var topologyProvider = new StubTopologyProvider(model);
            var scheduledService = new StubScheduledMessageService(store);
            IOptions<ManagementOptions> optionsWrapper = Options.Create(managementOptions);

            var catalog = new StubCatalogStore(new BrokerDiagnosticsCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStats: new Dictionary<string, (bool, long)>(StringComparer.OrdinalIgnoreCase)
                {
                    ["q_orders"] = (true, 1),
                    ["q_orders_dlq"] = (true, 0),
                    ["q_retry"] = (true, 0),
                    ["q_broker_bus"] = (true, busQueueDepth),
                    ["q_scheduler"] = (true, schedulerQueueDepth),
                },
                QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                ConversationStates: [],
                TransmissionErrors: []));

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.WebHost.UseUrls("http://127.0.0.1:0");

            builder.Services.AddSingleton(new ScheduledMessageManagementService(
                topologyProvider,
                store,
                scheduledService,
                serializer,
                optionsWrapper));
            builder.Services.AddSingleton(new PipelineDiagnosticsService(
                topologyProvider,
                catalog,
                store,
                new StubSubscriptionRegistry(),
                new StubReceiveDiagnostics(),
                optionsWrapper,
                new FixedTimeProvider(FixedNow)));

            builder.Services.AddOptions<BrokerSecurityOptions>();
            builder.Services.AddServiceBrokerManagementSecurity(ManagementAuthMode.Anonymous);

            WebApplication app = builder.Build();
            app.UseServiceBrokerManagementSecurity();
            app.MapServiceBrokerManagementApi();
            await app.StartAsync(ct);

            string baseAddress = app.Services.GetRequiredService<IServer>().Features
                .Get<IServerAddressesFeature>()!.Addresses.Single();
            return new TestManagementApp(app, new HttpClient { BaseAddress = new Uri(baseAddress) });
        }

        public async ValueTask DisposeAsync()
        {
            Http.Dispose();
            await _app.StopAsync(CancellationToken.None);
            await _app.DisposeAsync();
        }
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed class StubTopologyProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "svc-mgmt-ut";
        public ITopologyModel CurrentModel => model;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            Task.FromResult(model.Endpoints.Single(e => e.EndpointName == endpointName));
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class InMemoryScheduledStore : IScheduledMessageStore
    {
        public List<ScheduledMessageRecord> Records { get; } = [];

        public Task InsertAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid tokenId,
            Guid conversationHandle,
            ScheduledMessageOperationKind operationKind,
            string? targetEndpoint,
            string? partitionKey,
            IReadOnlyList<string>? messageTypes,
            ReadOnlyMemory<byte> envelopeJsonUtf8,
            DateTime scheduledEnqueueTimeUtc,
            DateTime createdAtUtc,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            bool deleteOnCompletion,
            DateTime dispatchedAtUtc,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<Guid?> CancelAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid tokenId,
            bool deleteOnCompletion,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(
            string schemaName,
            int maxCount,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>(
                [.. Records
                    .Where(static r => r.Status == ScheduledMessageStatus.Pending)
                    .OrderBy(static r => r.ScheduledEnqueueTimeUtc)
                    .Take(maxCount)]);

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<long>(Records.Count(static r => r.Status == ScheduledMessageStatus.Pending));
    }

    private sealed class StubScheduledMessageService(InMemoryScheduledStore store) : IScheduledMessageService
    {
        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default)
        {
            int idx = store.Records.FindIndex(r => r.TokenId == tokenId && r.Status == ScheduledMessageStatus.Pending);
            if (idx < 0)
            {
                return Task.FromResult(false);
            }

            store.Records.RemoveAt(idx);
            return Task.FromResult(true);
        }
    }

    private sealed class StubCatalogStore(BrokerDiagnosticsCatalogSnapshot snapshot) : IBrokerCatalogStore
    {
        public string TargetDescription => "localhost/sb_mgmt_ut";

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(string schemaName, int maxTransmissionErrors, CancellationToken cancellationToken = default) =>
            Task.FromResult(snapshot);

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(string schemaName, bool checkTransmissionQueue, bool checkDeadLetterDepth, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class StubSubscriptionRegistry : ISubscriptionRegistry
    {
        public Task UpsertSubscriptionsAsync(string schemaName, string subscriberServiceUri, string endpointName, IEnumerable<string> subscribedMessageTypes, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public void InvalidateCache()
        {
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);

        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, CancellationToken cancellationToken = default) =>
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
