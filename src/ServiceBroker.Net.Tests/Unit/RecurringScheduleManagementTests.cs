using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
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
/// HTTP-level unit tests covering Wave 4 Feature #20 recurring CRON schedule Management REST API endpoints,
/// origin isolation (<c>Grpc</c> vs <c>Manual</c>), redaction-safe partial <c>PUT</c>, RBAC, CSRF checks,
/// structured audit logging (<c>EventId 6106</c>), diagnostics KPI counts, options validation, and WebUI CSP.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed partial class RecurringScheduleManagementTests
{
    private const string OrdersEndpoint = "orders";
    private const string GrpcScheduleKey = "billing.grpc-job";
    private const string ManualScheduleKey = "ops.manual-job";
    private const string ViewerKey = "test-viewer-key-0123456789abcdef";
    private const string OperatorKey = "test-operator-key-0123456789abcdef";
    private const string PayloadReaderKey = "test-payload-reader-key-0123456789";
    private const string SecretPayloadValue = "super-sensitive-recurring-payload";
    private const string SecretHeaderValue = "Bearer super-secret-recurring-token";
    private const string CsrfHeaderName = "X-Requested-With";
    private const string CsrfHeaderValue = "ServiceBrokerWebUi";
    private const string WebUiResourceName = "ServiceBroker.Net.Service.WebUi.monitoring.html";
    private static readonly DateTimeOffset FixedNow = new(2026, 12, 20, 12, 0, 0, TimeSpan.Zero);
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>
    /// Gets or sets the MSTest execution context.
    /// </summary>
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void ManagementOptionsValidator_ValidatesRecurringPeekBounds()
    {
        var validator = new ManagementOptionsValidator();

        Assert.IsTrue(validator.Validate(null, new ManagementOptions()).Succeeded);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions
        {
            DefaultRecurringPeekCount = 10,
            MaxRecurringPeekCount = 10,
        }).Succeeded);

        Assert.IsTrue(validator.Validate(null, new ManagementOptions { DefaultRecurringPeekCount = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions { MaxRecurringPeekCount = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions
        {
            DefaultRecurringPeekCount = 100,
            MaxRecurringPeekCount = 50,
        }).Failed);
    }

    [TestMethod]
    public async Task GetRecurring_ReturnsOriginsClampsMaxCountAndEnforcesRedactionMatrix()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryRecurringStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedSchedule(store, serializer, GrpcScheduleKey, RecurringScheduleOrigin.Grpc, isPaused: false, "0 */5 * * *");
        SeedSchedule(store, serializer, ManualScheduleKey, RecurringScheduleOrigin.Manual, isPaused: true, "0 0 * * *");
        SeedSchedule(store, serializer, "extra.schedule-1", RecurringScheduleOrigin.Grpc, isPaused: false, "*/10 * * * *");
        SeedSchedule(store, serializer, "extra.schedule-2", RecurringScheduleOrigin.Manual, isPaused: false, "*/15 * * * *");

        // 1. EnablePayloadInspection = false (even with PayloadReader role) -> redacted!
        var noInspectOpts = new ManagementOptions
        {
            DefaultRecurringPeekCount = 2,
            MaxRecurringPeekCount = 3,
            EnablePayloadInspection = false,
        };
        await using (TestRecurringApp app = await TestRecurringApp.StartAsync(store, serializer, noInspectOpts, ManagementAuthMode.ApiKey, ct))
        {
            using HttpRequestMessage req = CreateAuthedRequest(HttpMethod.Get, "/api/v1/recurring", PayloadReaderKey);
            using HttpResponseMessage resp = await app.Http.SendAsync(req, ct);
            Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);

            string rawJson = await resp.Content.ReadAsStringAsync(ct);
            Assert.DoesNotContain(SecretPayloadValue, rawJson, StringComparison.Ordinal);
            Assert.DoesNotContain(SecretHeaderValue, rawJson, StringComparison.Ordinal);

            RecurringSchedulesResponse? body = JsonSerializer.Deserialize<RecurringSchedulesResponse>(rawJson, JsonOptions);
            Assert.IsNotNull(body);
            Assert.IsFalse(body.PayloadInspectionEnabled);
            Assert.AreEqual(2, body.Count);
            Assert.AreEqual(4, body.TotalCount);
            Assert.AreEqual(3, body.ActiveCount);
            Assert.AreEqual(1, body.PausedCount);
            Assert.IsTrue(body.Schedules.All(static s => s.PayloadRedacted && s.Payload is null));
            Assert.AreEqual("[REDACTED]", body.Schedules[0].Headers!["Authorization"]);
            Assert.AreEqual("trace-ok", body.Schedules[0].Headers!["x-trace"]);

            // Clamp low & high
            using HttpRequestMessage lowReq = CreateAuthedRequest(HttpMethod.Get, "/api/v1/recurring?maxCount=0", PayloadReaderKey);
            RecurringSchedulesResponse? lowResp = await (await app.Http.SendAsync(lowReq, ct))
                .Content.ReadFromJsonAsync<RecurringSchedulesResponse>(JsonOptions, ct);
            Assert.AreEqual(1, lowResp!.Count);

            using HttpRequestMessage highReq = CreateAuthedRequest(HttpMethod.Get, "/api/v1/recurring?maxCount=999", PayloadReaderKey);
            RecurringSchedulesResponse? highResp = await (await app.Http.SendAsync(highReq, ct))
                .Content.ReadFromJsonAsync<RecurringSchedulesResponse>(JsonOptions, ct);
            Assert.AreEqual(3, highResp!.Count);
        }

        // 2. EnablePayloadInspection = true WITHOUT PayloadReader (Operator role) -> still redacted!
        var inspectOpts = new ManagementOptions { EnablePayloadInspection = true };
        await using (TestRecurringApp app = await TestRecurringApp.StartAsync(store, serializer, inspectOpts, ManagementAuthMode.ApiKey, ct))
        {
            using HttpRequestMessage opReq = CreateAuthedRequest(HttpMethod.Get, "/api/v1/recurring", OperatorKey);
            RecurringSchedulesResponse? opResp = await (await app.Http.SendAsync(opReq, ct))
                .Content.ReadFromJsonAsync<RecurringSchedulesResponse>(JsonOptions, ct);
            Assert.IsNotNull(opResp);
            Assert.IsFalse(opResp.PayloadInspectionEnabled);
            Assert.IsTrue(opResp.Schedules.All(static s => s.PayloadRedacted && s.Payload is null));

            // 3. EnablePayloadInspection = true WITH PayloadReader -> unredacted payload, scrubbed bearer secret!
            using HttpRequestMessage readerReq = CreateAuthedRequest(HttpMethod.Get, "/api/v1/recurring", PayloadReaderKey);
            RecurringSchedulesResponse? readerResp = await (await app.Http.SendAsync(readerReq, ct))
                .Content.ReadFromJsonAsync<RecurringSchedulesResponse>(JsonOptions, ct);
            Assert.IsNotNull(readerResp);
            Assert.IsTrue(readerResp.PayloadInspectionEnabled);
            Assert.IsTrue(readerResp.Schedules.Any(static s => s.Origin == RecurringScheduleOrigin.Grpc));
            Assert.IsTrue(readerResp.Schedules.Any(static s => s.Origin == RecurringScheduleOrigin.Manual));
            Assert.IsTrue(readerResp.Schedules.All(static s => !s.PayloadRedacted && s.Payload.HasValue));
            Assert.AreEqual(SecretPayloadValue, readerResp.Schedules[0].Payload!.Value.GetProperty("secret").GetString());
            Assert.AreEqual("Bearer [REDACTED]", readerResp.Schedules[0].Headers!["Authorization"]);
            Assert.AreEqual("trace-ok", readerResp.Schedules[0].Headers!["x-trace"]);
        }
    }

    [TestMethod]
    public async Task PostRecurring_CreatesManualSendAndPublish_ValidatesInput_AndRejectsDuplicatesWith409()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryRecurringStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedSchedule(store, serializer, GrpcScheduleKey, RecurringScheduleOrigin.Grpc, isPaused: false, "0 */5 * * *");

        await using TestRecurringApp app = await TestRecurringApp.StartAsync(
            store,
            serializer,
            new ManagementOptions { EnablePayloadInspection = false, ReadOnlyMode = false },
            ManagementAuthMode.Anonymous,
            ct);

        // 1. Valid Send creation -> 201 Created + Location + redacted response
        using JsonDocument payloadDoc = JsonDocument.Parse("""{"job":"nightly"}""");
        var sendReq = new CreateManualRecurringScheduleRequest(
            ScheduleKey: "ops.send-job",
            CronExpression: "0 */10 * * *",
            TimeZoneId: "UTC",
            MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
            OperationKind: ScheduledMessageOperationKind.Send,
            TargetEndpoint: OrdersEndpoint,
            MessageType: "urn:message:orders:nightly:v1",
            MessageTypes: null,
            PartitionKey: "p1",
            TimeToLiveMs: 60_000,
            Headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["x-source"] = "webui" },
            Payload: payloadDoc.RootElement.Clone());

        using HttpResponseMessage sendResp = await app.Http.PostAsJsonAsync("/api/v1/recurring", sendReq, JsonOptions, ct);
        Assert.AreEqual(HttpStatusCode.Created, sendResp.StatusCode);
        Assert.AreEqual("/api/v1/recurring/ops.send-job", sendResp.Headers.Location?.ToString());

        RecurringScheduleDto? createdSend = await sendResp.Content.ReadFromJsonAsync<RecurringScheduleDto>(JsonOptions, ct);
        Assert.IsNotNull(createdSend);
        Assert.AreEqual("ops.send-job", createdSend.ScheduleKey);
        Assert.AreEqual(RecurringScheduleOrigin.Manual, createdSend.Origin);
        Assert.AreEqual(ScheduledMessageOperationKind.Send, createdSend.OperationKind);
        Assert.AreEqual(OrdersEndpoint, createdSend.TargetEndpoint);
        Assert.IsTrue(createdSend.PayloadRedacted);
        Assert.IsNull(createdSend.Payload);

        // 2. Valid Publish creation -> 201 Created
        var pubReq = sendReq with
        {
            ScheduleKey = "ops.publish-job",
            OperationKind = ScheduledMessageOperationKind.Publish,
            TargetEndpoint = null,
            MessageType = "urn:message:orders:event:v1",
            MessageTypes = ["urn:message:orders:event:v1"],
            TimeZoneId = null,
        };
        using HttpResponseMessage pubResp = await app.Http.PostAsJsonAsync("/api/v1/recurring", pubReq, JsonOptions, ct);
        Assert.AreEqual(HttpStatusCode.Created, pubResp.StatusCode);
        Assert.AreEqual("/api/v1/recurring/ops.publish-job", pubResp.Headers.Location?.ToString());

        // 3. Duplicate against Grpc origin -> 409 Conflict
        using HttpResponseMessage dupGrpc = await app.Http.PostAsJsonAsync(
            "/api/v1/recurring",
            sendReq with { ScheduleKey = GrpcScheduleKey },
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.Conflict, dupGrpc.StatusCode);
        Assert.AreEqual("application/problem+json", dupGrpc.Content.Headers.ContentType?.MediaType);

        // 4. Duplicate against Manual origin -> 409 Conflict
        using HttpResponseMessage dupManual = await app.Http.PostAsJsonAsync(
            "/api/v1/recurring",
            sendReq,
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.Conflict, dupManual.StatusCode);

        // 5. Validation failures -> 400 Bad Request
        using JsonDocument nullDoc = JsonDocument.Parse("null");
        CreateManualRecurringScheduleRequest[] invalidRequests =
        [
            sendReq with { ScheduleKey = "bad/key with spaces" },
            sendReq with { ScheduleKey = "bad-cron", CronExpression = "not-a-cron" },
            sendReq with { ScheduleKey = "bad-tz", TimeZoneId = "No/Such_Zone" },
            sendReq with { ScheduleKey = "bad-ttl", TimeToLiveMs = 0 },
            sendReq with { ScheduleKey = "bad-null-payload", Payload = nullDoc.RootElement.Clone() },
            sendReq with { ScheduleKey = "bad-reserved-header", Headers = new Dictionary<string, string> { ["sb-custom"] = "x" } },
            sendReq with { ScheduleKey = "bad-empty-header", Headers = new Dictionary<string, string> { [" "] = "x" } },
            sendReq with { ScheduleKey = "bad-send-target", TargetEndpoint = null },
            sendReq with { ScheduleKey = "bad-publish-type", OperationKind = ScheduledMessageOperationKind.Publish, TargetEndpoint = null, MessageType = "", MessageTypes = [] },
        ];

        foreach (CreateManualRecurringScheduleRequest invalid in invalidRequests)
        {
            using HttpResponseMessage badResp = await app.Http.PostAsJsonAsync("/api/v1/recurring", invalid, JsonOptions, ct);
            Assert.AreEqual(HttpStatusCode.BadRequest, badResp.StatusCode, $"Expected 400 for key='{invalid.ScheduleKey}'.");
        }
    }

    [TestMethod]
    public async Task PutRecurring_EditsManualPreservingPausedAndRedactedPayload_RejectsGrpcAndUnknown()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryRecurringStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedSchedule(store, serializer, GrpcScheduleKey, RecurringScheduleOrigin.Grpc, isPaused: false, "0 */5 * * *");
        SeedSchedule(store, serializer, ManualScheduleKey, RecurringScheduleOrigin.Manual, isPaused: true, "0 0 * * *");

        await using TestRecurringApp app = await TestRecurringApp.StartAsync(
            store,
            serializer,
            new ManagementOptions { EnablePayloadInspection = false, ReadOnlyMode = false },
            ManagementAuthMode.Anonymous,
            ct);

        // 1. Update Manual paused schedule with omitted payload & headers -> 200 OK, preserves IsPaused & stored payload/headers!
        var partialUpdate = new UpdateManualRecurringScheduleRequest(
            CronExpression: "0 30 * * * *",
            TimeZoneId: "UTC",
            MisfirePolicy: RecurringMisfirePolicy.FireOnceIfMissed,
            OperationKind: ScheduledMessageOperationKind.Send,
            TargetEndpoint: OrdersEndpoint,
            MessageType: "urn:message:orders:manual:v1",
            MessageTypes: null,
            PartitionKey: "updated-pk",
            TimeToLiveMs: 120_000,
            Headers: null,
            Payload: null);

        using HttpResponseMessage okResp = await app.Http.PutAsJsonAsync(
            $"/api/v1/recurring/{ManualScheduleKey}",
            partialUpdate,
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.OK, okResp.StatusCode);

        RecurringScheduleDto? updated = await okResp.Content.ReadFromJsonAsync<RecurringScheduleDto>(JsonOptions, ct);
        Assert.IsNotNull(updated);
        Assert.IsTrue(updated.IsPaused, "Updating a paused schedule must preserve IsPaused=true.");
        Assert.AreEqual("0 30 * * * *", updated.CronExpression);
        Assert.AreEqual(RecurringMisfirePolicy.FireOnceIfMissed, updated.MisfirePolicy);
        Assert.AreEqual("updated-pk", updated.PartitionKey);
        Assert.IsTrue(updated.PayloadRedacted);
        Assert.IsNull(updated.Payload);

        // Confirm stored envelope kept original redacted payload & Authorization header verbatim!
        RecurringScheduleRecord persisted = store.Records[ManualScheduleKey];
        MessageEnvelope storedEnvelope = serializer.DeserializeEnvelope(persisted.EnvelopeJsonUtf8);
        Assert.AreEqual(SecretPayloadValue, storedEnvelope.Payload.GetProperty("secret").GetString());
        Assert.AreEqual(SecretHeaderValue, storedEnvelope.Headers!["Authorization"]);
        Assert.AreEqual("trace-ok", storedEnvelope.Headers["x-trace"]);

        // 2. PUT targeting Grpc schedule -> 403 Forbidden
        using HttpResponseMessage grpcForbidden = await app.Http.PutAsJsonAsync(
            $"/api/v1/recurring/{GrpcScheduleKey}",
            partialUpdate,
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.Forbidden, grpcForbidden.StatusCode);
        Assert.AreEqual("application/problem+json", grpcForbidden.Content.Headers.ContentType?.MediaType);

        // 3. PUT targeting unknown key -> 404 Not Found
        using HttpResponseMessage notFound = await app.Http.PutAsJsonAsync(
            "/api/v1/recurring/does-not-exist",
            partialUpdate,
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.NotFound, notFound.StatusCode);

        // 4. Invalid PUT -> 400 Bad Request
        using HttpResponseMessage badCron = await app.Http.PutAsJsonAsync(
            $"/api/v1/recurring/{ManualScheduleKey}",
            partialUpdate with { CronExpression = "invalid" },
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, badCron.StatusCode);

        using HttpResponseMessage badHeader = await app.Http.PutAsJsonAsync(
            $"/api/v1/recurring/{ManualScheduleKey}",
            partialUpdate with { Headers = new Dictionary<string, string> { ["sb-bad"] = "1" } },
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, badHeader.StatusCode);
    }

    [TestMethod]
    public async Task PutRecurring_RoutingKey_PreservesWhenOmitted_UpdatesWhenProvided_ClearsWhenEmpty()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryRecurringStore();
        var serializer = new SystemTextJsonMessageSerializer();
        await using TestRecurringApp app = await TestRecurringApp.StartAsync(
            store,
            serializer,
            new ManagementOptions { EnablePayloadInspection = true, ReadOnlyMode = false },
            ManagementAuthMode.Anonymous,
            ct);

        using JsonDocument payloadDoc = JsonDocument.Parse("""{"job":"rk-test"}""");
        var createReq = new CreateManualRecurringScheduleRequest(
            ScheduleKey: "ops.rk-job",
            CronExpression: "0 */10 * * *",
            TimeZoneId: "UTC",
            MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
            OperationKind: ScheduledMessageOperationKind.Publish,
            TargetEndpoint: null,
            MessageType: "urn:message:orders:rk:v1",
            MessageTypes: ["urn:message:orders:rk:v1"],
            PartitionKey: null,
            TimeToLiveMs: null,
            Headers: null,
            Payload: payloadDoc.RootElement.Clone(),
            RoutingKey: "orders.eu.nightly");

        using HttpResponseMessage createdResp = await app.Http.PostAsJsonAsync("/api/v1/recurring", createReq, JsonOptions, ct);
        Assert.AreEqual(HttpStatusCode.Created, createdResp.StatusCode);
        RecurringScheduleDto? created = await createdResp.Content.ReadFromJsonAsync<RecurringScheduleDto>(JsonOptions, ct);
        Assert.AreEqual("orders.eu.nightly", created!.RoutingKey);

        // Omitted (null) routing key preserves existing value.
        var preserveReq = new UpdateManualRecurringScheduleRequest(
            CronExpression: "0 */15 * * *",
            TimeZoneId: "UTC",
            MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
            OperationKind: ScheduledMessageOperationKind.Publish,
            TargetEndpoint: null,
            MessageType: "urn:message:orders:rk:v1",
            MessageTypes: ["urn:message:orders:rk:v1"],
            PartitionKey: null,
            TimeToLiveMs: null,
            Headers: null,
            Payload: null,
            RoutingKey: null);
        using HttpResponseMessage preserveResp = await app.Http.PutAsJsonAsync("/api/v1/recurring/ops.rk-job", preserveReq, JsonOptions, ct);
        Assert.AreEqual(HttpStatusCode.OK, preserveResp.StatusCode);
        Assert.AreEqual("orders.eu.nightly", (await preserveResp.Content.ReadFromJsonAsync<RecurringScheduleDto>(JsonOptions, ct))!.RoutingKey);

        // Non-empty routing key replaces existing value.
        using HttpResponseMessage updateResp = await app.Http.PutAsJsonAsync("/api/v1/recurring/ops.rk-job", preserveReq with { RoutingKey = "orders.ap.daily" }, JsonOptions, ct);
        Assert.AreEqual(HttpStatusCode.OK, updateResp.StatusCode);
        Assert.AreEqual("orders.ap.daily", (await updateResp.Content.ReadFromJsonAsync<RecurringScheduleDto>(JsonOptions, ct))!.RoutingKey);

        // Empty string explicitly clears routing key.
        using HttpResponseMessage clearResp = await app.Http.PutAsJsonAsync("/api/v1/recurring/ops.rk-job", preserveReq with { RoutingKey = string.Empty }, JsonOptions, ct);
        Assert.AreEqual(HttpStatusCode.OK, clearResp.StatusCode);
        Assert.IsNull((await clearResp.Content.ReadFromJsonAsync<RecurringScheduleDto>(JsonOptions, ct))!.RoutingKey);
    }

    [TestMethod]
    public async Task OperationalControls_WorkForBothOrigins_EnforceRbacReadOnlyAndAuditZeroSecretLeakage()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryRecurringStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedSchedule(store, serializer, GrpcScheduleKey, RecurringScheduleOrigin.Grpc, isPaused: false, "0 */5 * * *");
        SeedSchedule(store, serializer, ManualScheduleKey, RecurringScheduleOrigin.Manual, isPaused: false, "0 0 * * *");

        // 1. RBAC matrix (ApiKey mode, writable)
        await using (TestRecurringApp app = await TestRecurringApp.StartAsync(
            store,
            serializer,
            new ManagementOptions { ReadOnlyMode = false, EnablePayloadInspection = false },
            ManagementAuthMode.ApiKey,
            ct))
        {
            // Viewer: GET 200, capabilities false, all mutations 403
            ManagementAuthMeDto? viewerMe = await GetAuthMeAsync(app.Http, ViewerKey, ct);
            Assert.IsFalse(viewerMe!.Capabilities.CanManageRecurringSchedules);

            using (HttpResponseMessage viewerList = await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Get, "/api/v1/recurring", ViewerKey), ct))
            {
                Assert.AreEqual(HttpStatusCode.OK, viewerList.StatusCode);
            }

            using JsonDocument pDoc = JsonDocument.Parse("""{"x":1}""");
            var createBody = new CreateManualRecurringScheduleRequest(
                "viewer.denied",
                "0 * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                OrdersEndpoint,
                "urn:message:orders:v:v1",
                null,
                null,
                null,
                null,
                pDoc.RootElement.Clone());
            var updateBody = new UpdateManualRecurringScheduleRequest(
                "0 * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                OrdersEndpoint,
                "urn:message:orders:v:v1",
                null,
                null,
                null,
                null,
                null);

            Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.SendAsync(CreateAuthedJsonRequest(HttpMethod.Post, "/api/v1/recurring", ViewerKey, createBody), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.SendAsync(CreateAuthedJsonRequest(HttpMethod.Put, $"/api/v1/recurring/{ManualScheduleKey}", ViewerKey, updateBody), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, $"/api/v1/recurring/{GrpcScheduleKey}/pause", ViewerKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, $"/api/v1/recurring/{GrpcScheduleKey}/resume", ViewerKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, $"/api/v1/recurring/{GrpcScheduleKey}/trigger", ViewerKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Delete, $"/api/v1/recurring/{GrpcScheduleKey}", ViewerKey), ct)).StatusCode);

            // Operator: capabilities true, operational controls succeed for BOTH Grpc and Manual origins
            ManagementAuthMeDto? opMe = await GetAuthMeAsync(app.Http, OperatorKey, ct);
            Assert.IsTrue(opMe!.Capabilities.CanManageRecurringSchedules);

            // Create + Update for audit verification with secrets in payload/headers
            using JsonDocument secretDoc = JsonDocument.Parse($$"""{"secret":"{{SecretPayloadValue}}"}""");
            var auditedCreate = createBody with
            {
                ScheduleKey = "ops.audited",
                Headers = new Dictionary<string, string> { ["x-secret"] = SecretHeaderValue },
                Payload = secretDoc.RootElement.Clone(),
            };
            Assert.AreEqual(HttpStatusCode.Created, (await app.Http.SendAsync(CreateAuthedJsonRequest(HttpMethod.Post, "/api/v1/recurring", OperatorKey, auditedCreate), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.OK, (await app.Http.SendAsync(CreateAuthedJsonRequest(HttpMethod.Put, "/api/v1/recurring/ops.audited", OperatorKey, updateBody), ct)).StatusCode);

            foreach (string key in new[] { GrpcScheduleKey, ManualScheduleKey })
            {
                using HttpResponseMessage pauseResp = await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, $"/api/v1/recurring/{key}/pause", OperatorKey), ct);
                Assert.AreEqual(HttpStatusCode.OK, pauseResp.StatusCode);
                RecurringScheduleActionResponse? paused = await pauseResp.Content.ReadFromJsonAsync<RecurringScheduleActionResponse>(JsonOptions, ct);
                Assert.IsTrue(paused!.IsPaused);
                Assert.IsTrue(paused.Changed);

                using HttpResponseMessage triggerResp = await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, $"/api/v1/recurring/{key}/trigger", OperatorKey), ct);
                Assert.AreEqual(HttpStatusCode.OK, triggerResp.StatusCode);
                TriggerRecurringScheduleResponse? triggered = await triggerResp.Content.ReadFromJsonAsync<TriggerRecurringScheduleResponse>(JsonOptions, ct);
                Assert.AreNotEqual(Guid.Empty, triggered!.MessageId);
                Assert.IsTrue(store.Records[key].IsPaused, "Trigger Now must not change pause state.");

                using HttpResponseMessage resumeResp = await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, $"/api/v1/recurring/{key}/resume", OperatorKey), ct);
                Assert.AreEqual(HttpStatusCode.OK, resumeResp.StatusCode);
                RecurringScheduleActionResponse? resumed = await resumeResp.Content.ReadFromJsonAsync<RecurringScheduleActionResponse>(JsonOptions, ct);
                Assert.IsFalse(resumed!.IsPaused);
                Assert.IsTrue(resumed.Changed);

                using HttpResponseMessage deleteResp = await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Delete, $"/api/v1/recurring/{key}", OperatorKey), ct);
                Assert.AreEqual(HttpStatusCode.OK, deleteResp.StatusCode);
                DeleteRecurringScheduleResponse? deleted = await deleteResp.Content.ReadFromJsonAsync<DeleteRecurringScheduleResponse>(JsonOptions, ct);
                Assert.IsTrue(deleted!.Deleted);
            }

            // Unknown key -> 404, invalid key -> 400
            Assert.AreEqual(HttpStatusCode.NotFound, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, "/api/v1/recurring/missing-key/pause", OperatorKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.NotFound, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, "/api/v1/recurring/missing-key/resume", OperatorKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.NotFound, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, "/api/v1/recurring/missing-key/trigger", OperatorKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.NotFound, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Delete, "/api/v1/recurring/missing-key", OperatorKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.BadRequest, (await app.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, "/api/v1/recurring/bad%20key/pause", OperatorKey), ct)).StatusCode);

            // Verify audit logs (EventId 6106) cover POST, PUT, pause, resume, trigger, DELETE with zero secret leakage!
            IReadOnlyList<CapturedLogEntry> auditLogs = app.LogProvider.Entries
                .Where(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuditOperationExecuted)
                .ToList();

            Assert.IsTrue(auditLogs.Any(static e => e.Message.Contains("action='CreateManualRecurringSchedule'", StringComparison.Ordinal) && e.Message.Contains("target='recurring:ops.audited'", StringComparison.Ordinal)));
            Assert.IsTrue(auditLogs.Any(static e => e.Message.Contains("action='UpdateManualRecurringSchedule'", StringComparison.Ordinal) && e.Message.Contains("target='recurring:ops.audited'", StringComparison.Ordinal)));
            Assert.IsTrue(auditLogs.Any(static e => e.Message.Contains("action='PauseRecurringSchedule'", StringComparison.Ordinal) && e.Message.Contains($"target='recurring:{GrpcScheduleKey}'", StringComparison.Ordinal)));
            Assert.IsTrue(auditLogs.Any(static e => e.Message.Contains("action='ResumeRecurringSchedule'", StringComparison.Ordinal) && e.Message.Contains($"target='recurring:{GrpcScheduleKey}'", StringComparison.Ordinal)));
            Assert.IsTrue(auditLogs.Any(static e => e.Message.Contains("action='TriggerRecurringSchedule'", StringComparison.Ordinal) && e.Message.Contains($"target='recurring:{ManualScheduleKey}'", StringComparison.Ordinal)));
            Assert.IsTrue(auditLogs.Any(static e => e.Message.Contains("action='DeleteRecurringSchedule'", StringComparison.Ordinal) && e.Message.Contains($"target='recurring:{ManualScheduleKey}'", StringComparison.Ordinal)));

            foreach (CapturedLogEntry entry in auditLogs)
            {
                Assert.DoesNotContain(SecretPayloadValue, entry.Message, StringComparison.Ordinal);
                Assert.DoesNotContain(SecretHeaderValue, entry.Message, StringComparison.Ordinal);
                Assert.DoesNotContain(OperatorKey, entry.Message, StringComparison.Ordinal);
            }
        }

        // 2. ReadOnlyMode = true -> capabilities false & all mutations 403
        SeedSchedule(store, serializer, GrpcScheduleKey, RecurringScheduleOrigin.Grpc, isPaused: false, "0 */5 * * *");
        await using (TestRecurringApp roApp = await TestRecurringApp.StartAsync(
            store,
            serializer,
            new ManagementOptions { ReadOnlyMode = true },
            ManagementAuthMode.ApiKey,
            ct))
        {
            ManagementAuthMeDto? opMe = await GetAuthMeAsync(roApp.Http, OperatorKey, ct);
            Assert.IsFalse(opMe!.Capabilities.CanManageRecurringSchedules);
            Assert.AreEqual(HttpStatusCode.Forbidden, (await roApp.Http.SendAsync(CreateAuthedRequest(HttpMethod.Post, $"/api/v1/recurring/{GrpcScheduleKey}/pause", OperatorKey), ct)).StatusCode);
            Assert.AreEqual(HttpStatusCode.Forbidden, (await roApp.Http.SendAsync(CreateAuthedRequest(HttpMethod.Delete, $"/api/v1/recurring/{GrpcScheduleKey}", OperatorKey), ct)).StatusCode);
        }
    }

    [TestMethod]
    public async Task CookieAuthenticatedMutations_WithoutCsrfHeader_AreRejectedWith403()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryRecurringStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedSchedule(store, serializer, ManualScheduleKey, RecurringScheduleOrigin.Manual, isPaused: false, "0 */5 * * *");

        await using TestRecurringApp app = await TestRecurringApp.StartAsync(
            store,
            serializer,
            new ManagementOptions { ReadOnlyMode = false },
            ManagementAuthMode.Anonymous,
            ct,
            simulateCookieAuth: true);

        using JsonDocument doc = JsonDocument.Parse("""{"k":"v"}""");
        var createBody = new CreateManualRecurringScheduleRequest(
            "csrf.blocked",
            "0 * * * *",
            "UTC",
            RecurringMisfirePolicy.SkipMissed,
            ScheduledMessageOperationKind.Send,
            OrdersEndpoint,
            "urn:message:orders:csrf:v1",
            null,
            null,
            null,
            null,
            doc.RootElement.Clone());
        var updateBody = new UpdateManualRecurringScheduleRequest(
            "0 * * * *",
            "UTC",
            RecurringMisfirePolicy.SkipMissed,
            ScheduledMessageOperationKind.Send,
            OrdersEndpoint,
            "urn:message:orders:csrf:v1",
            null,
            null,
            null,
            null,
            null);

        Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.PostAsJsonAsync("/api/v1/recurring", createBody, JsonOptions, ct)).StatusCode);
        Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.PutAsJsonAsync($"/api/v1/recurring/{ManualScheduleKey}", updateBody, JsonOptions, ct)).StatusCode);
        Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.PostAsync($"/api/v1/recurring/{ManualScheduleKey}/pause", null, ct)).StatusCode);
        Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.PostAsync($"/api/v1/recurring/{ManualScheduleKey}/resume", null, ct)).StatusCode);
        Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.PostAsync($"/api/v1/recurring/{ManualScheduleKey}/trigger", null, ct)).StatusCode);
        Assert.AreEqual(HttpStatusCode.Forbidden, (await app.Http.DeleteAsync($"/api/v1/recurring/{ManualScheduleKey}", ct)).StatusCode);

        // With CSRF header -> succeeds!
        using var allowedPause = new HttpRequestMessage(HttpMethod.Post, $"/api/v1/recurring/{ManualScheduleKey}/pause");
        allowedPause.Headers.Add(CsrfHeaderName, CsrfHeaderValue);
        Assert.AreEqual(HttpStatusCode.OK, (await app.Http.SendAsync(allowedPause, ct)).StatusCode);
    }

    [TestMethod]
    public async Task DiagnosticsOverview_PopulatesActiveRecurringScheduleCount()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var store = new InMemoryRecurringStore();
        var serializer = new SystemTextJsonMessageSerializer();
        SeedSchedule(store, serializer, GrpcScheduleKey, RecurringScheduleOrigin.Grpc, isPaused: false, "0 */5 * * *");
        SeedSchedule(store, serializer, ManualScheduleKey, RecurringScheduleOrigin.Manual, isPaused: true, "0 0 * * *");
        SeedSchedule(store, serializer, "active.second", RecurringScheduleOrigin.Manual, isPaused: false, "0 1 * * *");

        await using TestRecurringApp app = await TestRecurringApp.StartAsync(
            store,
            serializer,
            new ManagementOptions(),
            ManagementAuthMode.Anonymous,
            ct);

        PipelineOverviewDto? overview = await app.Http.GetFromJsonAsync<PipelineOverviewDto>(
            "/api/v1/diagnostics/overview",
            JsonOptions,
            ct);
        Assert.IsNotNull(overview);
        Assert.AreEqual(2L, overview.ActiveRecurringScheduleCount);
    }

    [TestMethod]
    public async Task MonitoringWebUi_HasRecurringPanelSingleScriptSha256CspAndZeroInlineHandlers()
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
        using HttpResponseMessage resp = await http.GetAsync("/", ct);
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);

        Assert.IsTrue(resp.Headers.TryGetValues("Content-Security-Policy", out IEnumerable<string>? cspValues));
        string csp = cspValues.Single();
        string html = Encoding.UTF8.GetString(await resp.Content.ReadAsByteArrayAsync(ct));

        // Verify strictly one <script> block and matching SHA-256 CSP hash
        int openIndex = html.IndexOf("<script>", StringComparison.Ordinal);
        Assert.IsGreaterThanOrEqualTo(0, openIndex);
        int contentStart = openIndex + "<script>".Length;
        Assert.AreEqual(-1, html.IndexOf("<script>", contentStart, StringComparison.Ordinal));
        int closeIndex = html.IndexOf("</script>", contentStart, StringComparison.Ordinal);
        Assert.IsGreaterThan(contentStart, closeIndex);
        string scriptContent = html[contentStart..closeIndex];
        string expectedHash = Convert.ToBase64String(SHA256.HashData(Encoding.UTF8.GetBytes(scriptContent)));
        Assert.Contains($"script-src 'self' 'sha256-{expectedHash}'", csp, StringComparison.Ordinal);

        // Zero inline event handlers
        Assert.IsFalse(InlineEventHandlerRegex().IsMatch(html), $"Embedded {WebUiResourceName} must not contain inline event handlers.");

        // Wave 4 Recurring Schedules WebUI elements
        Assert.Contains("id=\"kpiRecurring\"", html, StringComparison.Ordinal);
        Assert.Contains("id=\"tab-btn-recurring\"", html, StringComparison.Ordinal);
        Assert.Contains("id=\"tab-recurring\"", html, StringComparison.Ordinal);
        Assert.Contains("id=\"btnCreateRecurring\"", html, StringComparison.Ordinal);
        Assert.Contains("id=\"recurringModal\"", html, StringComparison.Ordinal);
        Assert.Contains("id=\"recRoutingKey\"", html, StringComparison.Ordinal);
        Assert.Contains("routingKey: isEdit ? routingKey : (routingKey || null)", html, StringComparison.Ordinal);
        Assert.Contains("data-action=\"edit-recurring\"", html, StringComparison.Ordinal);
        Assert.Contains("data-action=\"pause-recurring\"", html, StringComparison.Ordinal);
        Assert.Contains("data-action=\"resume-recurring\"", html, StringComparison.Ordinal);
        Assert.Contains("data-action=\"trigger-recurring\"", html, StringComparison.Ordinal);
        Assert.Contains("data-action=\"delete-recurring\"", html, StringComparison.Ordinal);
        Assert.Contains("canManageRecurringSchedules", html, StringComparison.Ordinal);

        await app.StopAsync(ct);
    }

    private static HttpRequestMessage CreateAuthedRequest(HttpMethod method, string path, string apiKey)
    {
        var req = new HttpRequestMessage(method, path);
        req.Headers.Add("X-Api-Key", apiKey);
        req.Headers.Add(CsrfHeaderName, CsrfHeaderValue);
        return req;
    }

    private static HttpRequestMessage CreateAuthedJsonRequest<T>(HttpMethod method, string path, string apiKey, T body)
    {
        HttpRequestMessage req = CreateAuthedRequest(method, path, apiKey);
        req.Content = JsonContent.Create(body, options: JsonOptions);
        return req;
    }

    private static async Task<ManagementAuthMeDto?> GetAuthMeAsync(HttpClient http, string apiKey, CancellationToken ct)
    {
        using HttpRequestMessage req = CreateAuthedRequest(HttpMethod.Get, "/api/v1/auth/me", apiKey);
        using HttpResponseMessage resp = await http.SendAsync(req, ct);
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        return await resp.Content.ReadFromJsonAsync<ManagementAuthMeDto>(JsonOptions, ct);
    }

    private static void SeedSchedule(
        InMemoryRecurringStore store,
        SystemTextJsonMessageSerializer serializer,
        string scheduleKey,
        RecurringScheduleOrigin origin,
        bool isPaused,
        string cronExpression)
    {
        using JsonDocument doc = JsonDocument.Parse($$"""{"secret":"{{SecretPayloadValue}}"}""");
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:seeded:v1",
            MessageTypes = ["urn:message:orders:seeded:v1"],
            SchemaVersion = 1,
            SentAt = FixedNow,
            SourceService = "//servicebroker.net/services/broker/bus",
            DestinationService = "//servicebroker.net/services/orders",
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = SecretHeaderValue,
                ["x-trace"] = "trace-ok",
            },
            Payload = doc.RootElement.Clone(),
        };

        store.Records[scheduleKey] = new RecurringScheduleRecord(
            ScheduleKey: scheduleKey,
            ConversationHandle: isPaused ? null : Guid.CreateVersion7(),
            Origin: origin,
            CronExpression: cronExpression,
            TimeZoneId: "UTC",
            MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
            OperationKind: ScheduledMessageOperationKind.Send,
            TargetEndpoint: OrdersEndpoint,
            PartitionKey: null,
            MessageTypes: [],
            EnvelopeJsonUtf8: serializer.SerializeEnvelope(envelope),
            TimeToLiveMs: 60_000,
            IsPaused: isPaused,
            NextFireTimeUtc: isPaused ? null : FixedNow.AddMinutes(5),
            LastFireTimeUtc: null,
            TotalFireCount: 0,
            CreatedAtUtc: FixedNow,
            UpdatedAtUtc: FixedNow);
    }

    private sealed record CapturedLogEntry(int EventId, LogLevel Level, string Message);

    private sealed class TestLoggerProvider : ILoggerProvider
    {
        private readonly ConcurrentQueue<CapturedLogEntry> _entries = new();
        public IReadOnlyList<CapturedLogEntry> Entries => [.. _entries];
        public ILogger CreateLogger(string categoryName) => new TestLogger(_entries);
        public void Dispose()
        {
        }

        private sealed class TestLogger(ConcurrentQueue<CapturedLogEntry> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                entries.Enqueue(new CapturedLogEntry(eventId.Id, logLevel, formatter(state, exception)));
            }
        }
    }

    private sealed class TestRecurringApp : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private TestRecurringApp(WebApplication app, HttpClient http, TestLoggerProvider logProvider)
        {
            _app = app;
            Http = http;
            LogProvider = logProvider;
        }

        public HttpClient Http { get; }
        public TestLoggerProvider LogProvider { get; }

        public static async Task<TestRecurringApp> StartAsync(
            InMemoryRecurringStore store,
            SystemTextJsonMessageSerializer serializer,
            ManagementOptions managementOptions,
            ManagementAuthMode authMode,
            CancellationToken ct,
            bool simulateCookieAuth = false)
        {
            TopologyModel model = TopologyModel.Build(new TopologyOptions
            {
                SchemaName = "sb",
                Endpoints = { new EndpointTopologyDefinition(OrdersEndpoint) },
            });
            var topologyProvider = new StubTopologyProvider(model);
            var recurringService = new StubRecurringScheduleService(store, serializer);
            IOptions<ManagementOptions> mgmtWrapper = Options.Create(managementOptions);
            var logProvider = new TestLoggerProvider();

            var catalog = new StubCatalogStore(new BrokerDiagnosticsCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStats: new Dictionary<string, (bool, long)>(StringComparer.OrdinalIgnoreCase)
                {
                    ["q_orders"] = (true, 0),
                    ["q_orders_dlq"] = (true, 0),
                    ["q_retry"] = (true, 0),
                    ["q_broker_bus"] = (true, 0),
                    ["q_scheduler"] = (true, 0),
                },
                QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                ConversationStates: [],
                TransmissionErrors: []));

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.Logging.AddProvider(logProvider);
            builder.Logging.SetMinimumLevel(LogLevel.Information);
            builder.WebHost.UseUrls("http://127.0.0.1:0");

            builder.Services.AddSingleton(mgmtWrapper);
            builder.Services.AddSingleton(new RecurringScheduleManagementService(
                topologyProvider,
                store,
                recurringService,
                serializer,
                mgmtWrapper,
                Options.Create(new SqlServerTransportOptions()),
                new FixedTimeProvider(FixedNow)));
            builder.Services.AddSingleton(new PipelineDiagnosticsService(
                topologyProvider,
                catalog,
                new StubScheduledStore(),
                new StubSubscriptionRegistry(),
                new StubReceiveDiagnostics(),
                mgmtWrapper,
                new FixedTimeProvider(FixedNow),
                recurringScheduleStore: store));

            builder.Services.Configure<BrokerSecurityOptions>(opts =>
            {
                opts.Management.Mode = authMode;
                if (authMode == ManagementAuthMode.ApiKey)
                {
                    opts.Management.ApiKeys =
                    [
                        new ApiKeyCredentialOptions { Principal = "viewer", KeySha256 = ComputeSha256Hex(ViewerKey), Roles = ["viewer"] },
                        new ApiKeyCredentialOptions { Principal = "operator", KeySha256 = ComputeSha256Hex(OperatorKey), Roles = ["operator"] },
                        new ApiKeyCredentialOptions { Principal = "payload", KeySha256 = ComputeSha256Hex(PayloadReaderKey), Roles = ["viewer", "payload-reader"] },
                    ];
                }
            });
            builder.Services.AddServiceBrokerManagementSecurity(authMode);

            WebApplication app = builder.Build();
            if (simulateCookieAuth)
            {
                app.Use(static (ctx, next) =>
                {
                    var identity = new ClaimsIdentity(
                        [new Claim(ClaimTypes.Name, "cookie-op"), new Claim(ClaimTypes.Role, "operator")],
                        BrokerSecuritySchemes.ManagementCookie);
                    ctx.User = new ClaimsPrincipal(identity);
                    return next(ctx);
                });
            }

            app.UseServiceBrokerManagementSecurity();
            app.MapServiceBrokerManagementApi();
            await app.StartAsync(ct);

            string baseAddress = app.Services.GetRequiredService<IServer>().Features
                .Get<IServerAddressesFeature>()!.Addresses.Single();
            return new TestRecurringApp(app, new HttpClient { BaseAddress = new Uri(baseAddress) }, logProvider);
        }

        public async ValueTask DisposeAsync()
        {
            Http.Dispose();
            await _app.StopAsync(CancellationToken.None);
            await _app.DisposeAsync();
            LogProvider.Dispose();
        }

        private static string ComputeSha256Hex(string input) =>
            Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed class StubTopologyProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "svc-rec-mgmt-ut";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            Task.FromResult(model.Endpoints.Single(e => e.EndpointName == endpointName));
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class InMemoryRecurringStore : IRecurringScheduleStore
    {
        public ConcurrentDictionary<string, RecurringScheduleRecord> Records { get; } = new(StringComparer.OrdinalIgnoreCase);

        public Task<RecurringScheduleLockedRow?> GetForUpsertLockedAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task UpdateDefinitionAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<RecurringScheduleLockedRow?> TryLockByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<RecurringScheduleLockedRow?> TryLockByKeyAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task RecordFireAndRearmAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime? lastFireTimeUtc, bool incrementFireCount, DateTime updatedAtUtc, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task SetPausedStateAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, bool isPaused, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime updatedAtUtc, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<(bool Deleted, Guid? OldConversationHandle)> DeleteAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<IReadOnlyList<string>> ListActiveKeysWithNullHandleAsync(string schemaName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<RecurringScheduleRecord>> ListAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<RecurringScheduleRecord>>(
                [.. Records.Values
                    .OrderBy(static r => r.IsPaused)
                    .ThenBy(static r => r.NextFireTimeUtc ?? DateTimeOffset.MaxValue)
                    .ThenBy(static r => r.ScheduleKey, StringComparer.OrdinalIgnoreCase)
                    .Take(maxCount)]);

        public Task<RecurringScheduleCounts> GetCountsAsync(string schemaName, CancellationToken cancellationToken = default)
        {
            long total = Records.Count;
            long paused = Records.Values.Count(static r => r.IsPaused);
            return Task.FromResult(new RecurringScheduleCounts(total, total - paused, paused));
        }
    }

    private sealed class StubRecurringScheduleService(InMemoryRecurringStore store, SystemTextJsonMessageSerializer serializer) : IRecurringScheduleService
    {
        public Task<RecurringScheduleUpsertOutcome> UpsertAsync(UpsertRecurringScheduleCommand command, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<RecurringScheduleRecord> CreateManualAsync(UpsertRecurringScheduleCommand command, CancellationToken cancellationToken = default)
        {
            if (store.Records.TryGetValue(command.ScheduleKey, out RecurringScheduleRecord? existing))
            {
                throw new RecurringScheduleAlreadyExistsException(command.ScheduleKey, existing.Origin);
            }

            var record = new RecurringScheduleRecord(
                ScheduleKey: command.ScheduleKey,
                ConversationHandle: Guid.CreateVersion7(),
                Origin: RecurringScheduleOrigin.Manual,
                CronExpression: command.CronExpression,
                TimeZoneId: command.TimeZoneId,
                MisfirePolicy: command.MisfirePolicy,
                OperationKind: command.OperationKind,
                TargetEndpoint: command.EndpointName,
                PartitionKey: command.PartitionKey,
                MessageTypes: command.MessageTypes,
                EnvelopeJsonUtf8: command.EnvelopeJsonUtf8,
                TimeToLiveMs: command.TimeToLiveMs,
                IsPaused: false,
                NextFireTimeUtc: FixedNow.AddMinutes(5),
                LastFireTimeUtc: null,
                TotalFireCount: 0,
                CreatedAtUtc: FixedNow,
                UpdatedAtUtc: FixedNow);
            store.Records[command.ScheduleKey] = record;
            return Task.FromResult(record);
        }

        public Task<RecurringScheduleRecord?> UpdateManualAsync(UpdateManualRecurringScheduleCommand command, CancellationToken cancellationToken = default)
        {
            if (!store.Records.TryGetValue(command.ScheduleKey, out RecurringScheduleRecord? existing))
            {
                return Task.FromResult<RecurringScheduleRecord?>(null);
            }

            if (existing.Origin != RecurringScheduleOrigin.Manual)
            {
                throw new RecurringScheduleOriginConflictException(command.ScheduleKey, existing.Origin, RecurringScheduleOrigin.Manual);
            }

            MessageEnvelope currentEnv = serializer.DeserializeEnvelope(existing.EnvelopeJsonUtf8);
            var nextHeaders = new Dictionary<string, string>(
                (command.HasHeadersUpdate ? command.Headers : currentEnv.Headers) ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                StringComparer.OrdinalIgnoreCase);
            if (command.HasRoutingKeyUpdate)
            {
                if (command.RoutingKey is not null)
                {
                    nextHeaders[ServiceBrokerHeaders.RoutingKey] = command.RoutingKey;
                }
                else
                {
                    nextHeaders.Remove(ServiceBrokerHeaders.RoutingKey);
                }
            }

            JsonElement nextPayload = command.HasPayloadUpdate
                ? command.Payload!.Value.Clone()
                : currentEnv.Payload.Clone();
            MessageEnvelope nextEnv = currentEnv with
            {
                MessageType = !string.IsNullOrWhiteSpace(command.MessageType) ? command.MessageType : currentEnv.MessageType,
                MessageTypes = command.MessageTypes.Count > 0 ? command.MessageTypes : currentEnv.MessageTypes,
                Headers = nextHeaders,
                Payload = nextPayload,
                RoutingKey = command.HasRoutingKeyUpdate ? command.RoutingKey : currentEnv.RoutingKey,
            };

            RecurringScheduleRecord updated = existing with
            {
                CronExpression = command.CronExpression,
                TimeZoneId = command.TimeZoneId,
                MisfirePolicy = command.MisfirePolicy,
                OperationKind = command.OperationKind,
                TargetEndpoint = command.EndpointName,
                PartitionKey = command.PartitionKey,
                MessageTypes = command.MessageTypes,
                TimeToLiveMs = command.TimeToLiveMs,
                EnvelopeJsonUtf8 = serializer.SerializeEnvelope(nextEnv),
                UpdatedAtUtc = FixedNow.AddSeconds(10),
            };
            store.Records[command.ScheduleKey] = updated;
            return Task.FromResult<RecurringScheduleRecord?>(updated);
        }

        public Task<RecurringScheduleActionOutcome> PauseAsync(string scheduleKey, CancellationToken cancellationToken = default)
        {
            if (!store.Records.TryGetValue(scheduleKey, out RecurringScheduleRecord? existing))
            {
                return Task.FromResult(new RecurringScheduleActionOutcome(scheduleKey, Found: false, IsPaused: false, NextFireTimeUtc: null, Changed: false));
            }

            if (existing.IsPaused)
            {
                return Task.FromResult(new RecurringScheduleActionOutcome(scheduleKey, Found: true, IsPaused: true, NextFireTimeUtc: null, Changed: false));
            }

            store.Records[scheduleKey] = existing with { IsPaused = true, ConversationHandle = null, NextFireTimeUtc = null };
            return Task.FromResult(new RecurringScheduleActionOutcome(scheduleKey, Found: true, IsPaused: true, NextFireTimeUtc: null, Changed: true));
        }

        public Task<RecurringScheduleActionOutcome> ResumeAsync(string scheduleKey, CancellationToken cancellationToken = default)
        {
            if (!store.Records.TryGetValue(scheduleKey, out RecurringScheduleRecord? existing))
            {
                return Task.FromResult(new RecurringScheduleActionOutcome(scheduleKey, Found: false, IsPaused: false, NextFireTimeUtc: null, Changed: false));
            }

            if (!existing.IsPaused)
            {
                return Task.FromResult(new RecurringScheduleActionOutcome(scheduleKey, Found: true, IsPaused: false, NextFireTimeUtc: existing.NextFireTimeUtc, Changed: false));
            }

            DateTimeOffset nextFire = FixedNow.AddMinutes(5);
            store.Records[scheduleKey] = existing with { IsPaused = false, ConversationHandle = Guid.CreateVersion7(), NextFireTimeUtc = nextFire };
            return Task.FromResult(new RecurringScheduleActionOutcome(scheduleKey, Found: true, IsPaused: false, NextFireTimeUtc: nextFire, Changed: true));
        }

        public Task<RecurringScheduleTriggerOutcome> TriggerNowAsync(string scheduleKey, CancellationToken cancellationToken = default)
        {
            if (!store.Records.TryGetValue(scheduleKey, out RecurringScheduleRecord? existing))
            {
                return Task.FromResult(new RecurringScheduleTriggerOutcome(scheduleKey, Found: false, MessageId: null, TriggeredAtUtc: null));
            }

            Guid msgId = Guid.CreateVersion7();
            store.Records[scheduleKey] = existing with { TotalFireCount = existing.TotalFireCount + 1, LastFireTimeUtc = FixedNow };
            return Task.FromResult(new RecurringScheduleTriggerOutcome(scheduleKey, Found: true, msgId, FixedNow));
        }

        public Task<bool> DeleteAsync(string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(store.Records.TryRemove(scheduleKey, out _));

        public Task<bool> ProcessDialogTimerAsync(IBrokerTransactionContext transaction, string schemaName, Guid timerHandle, List<Action> postCommitActions, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<int> ReconcileOrphanedTimersAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class StubScheduledStore : IScheduledMessageStore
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

    private sealed class StubCatalogStore(BrokerDiagnosticsCatalogSnapshot snapshot) : IBrokerCatalogStore
    {
        public string TargetDescription => "localhost/sb_rec_mgmt_ut";
        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(string schemaName, int maxTransmissionErrors, CancellationToken cancellationToken = default) =>
            Task.FromResult(snapshot);
        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(string schemaName, bool checkTransmissionQueue, bool checkDeadLetterDepth, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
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

    [GeneratedRegex(@"\bon[a-z]+\s*=", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex InlineEventHandlerRegex();
}
