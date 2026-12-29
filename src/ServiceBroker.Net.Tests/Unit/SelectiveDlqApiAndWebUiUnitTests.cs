using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service;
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
/// Wave 3 unit and zero-Docker Kestrel HTTP tests for filtered DLQ Peek, selective Replay/Purge RBAC,
/// <c>ReadOnlyMode</c>, cookie CSRF protection, enriched <c>EventId 6106</c> audit targets, and strict
/// script-hash CSP / DOM elements in <c>monitoring.html</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed partial class SelectiveDlqApiAndWebUiUnitTests
{
    private const string OrdersEndpoint = "orders";
    private const string BillingEndpoint = "billing";
    private const string SharedErrorsEndpoint = "shared-errors";
    private const string OrderCreatedUrn = "urn:message:orders:order-created:v1";
    private const string BillingFailedUrn = "urn:message:billing:invoice-failed:v1";
    private const string SecretPayloadValue = "top-secret-card-9999";
    private const string ViewerKey = "sb-w3-viewer-key-0001";
    private const string PayloadReaderKey = "sb-w3-payload-reader-key-0002";
    private const string OperatorKey = "sb-w3-operator-key-0003";
    private const string AdminKey = "sb-w3-admin-key-0004";
    private const string WebUiResourceName = "ServiceBroker.Net.Service.WebUi.monitoring.html";
    private const string ScriptOpenTag = "<script>";
    private const string ScriptCloseTag = "</script>";
    private const string OidcCookieName = ".ServiceBroker.Wave3.Csrf";
    private const string ProblemJsonMediaType = "application/problem+json";

    private static readonly DateTimeOffset BaseTime = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
    private static readonly Guid OrderRetryMsgId = Guid.Parse("10000000-0000-0000-0000-000000000001");
    private static readonly Guid BillingExpiredMsgId = Guid.Parse("10000000-0000-0000-0000-000000000002");
    private static readonly Guid OrderNonRetryMsgId = Guid.Parse("10000000-0000-0000-0000-000000000003");
    private static readonly Guid CorruptConvHandle = Guid.Parse("20000000-0000-0000-0000-000000000099");
    private const long CorruptSeqNumber = 42;

    private static readonly JsonSerializerOptions JsonWebOptions = new(JsonSerializerDefaults.Web);
    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    /// <summary>
    /// Gets or sets the MSTest execution context.
    /// </summary>
    public TestContext TestContext { get; set; } = null!;

    /// <summary>
    /// Verifies filtered <c>GET /api/v1/endpoints/{name}/dlq</c> returns <c>200 OK</c> with accurate
    /// <c>ScannedCount</c> and <c>HasMore</c>, rejects invalid date ranges and reasons with <c>400</c>,
    /// and preserves payload redaction for <c>Viewer</c> vs <c>PayloadReader</c>/<c>Admin</c>.
    /// </summary>
    [TestMethod]
    public async Task PeekEndpointDlq_FiltersValidationAndPayloadRedaction_BehaveAsSpecified()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            configureManagement: static mgmt =>
            {
                mgmt.EnablePayloadInspection = true;
                mgmt.ReadOnlyMode = false;
            },
            configureSecurity: ConfigureApiKeyAuth,
            ct: ct);

        using HttpClient viewerClient = CreateApiKeyClient(host.HttpAddress, ViewerKey);
        using HttpClient payloadReaderClient = CreateApiKeyClient(host.HttpAddress, PayloadReaderKey);
        using HttpClient adminClient = CreateApiKeyClient(host.HttpAddress, AdminKey);

        // Valid multi-filter query (messageType + reason + newerThanUtc + olderThanUtc + originalEndpoint)
        string query =
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq"
            + $"?maxCount=1"
            + $"&messageType={Uri.EscapeDataString(OrderCreatedUrn)}"
            + $"&reason=RetryExhausted"
            + $"&newerThanUtc={Uri.EscapeDataString(BaseTime.AddMinutes(-5).ToString("O"))}"
            + $"&olderThanUtc={Uri.EscapeDataString(BaseTime.AddMinutes(5).ToString("O"))}"
            + $"&originalEndpoint={OrdersEndpoint}";

        using HttpResponseMessage okResp = await viewerClient.GetAsync(query, ct);
        Assert.AreEqual(HttpStatusCode.OK, okResp.StatusCode);

        DeadLetterPeekResponse? viewerPeek = await okResp.Content.ReadFromJsonAsync<DeadLetterPeekResponse>(JsonWebOptions, ct);
        Assert.IsNotNull(viewerPeek);
        Assert.AreEqual(1, viewerPeek.Count);
        Assert.AreEqual(OrderRetryMsgId, viewerPeek.Messages[0].MessageId);
        Assert.AreEqual(OrdersEndpoint, viewerPeek.Messages[0].OriginalEndpoint);
        Assert.IsGreaterThanOrEqualTo(1, viewerPeek.ScannedCount);
        Assert.IsFalse(viewerPeek.PayloadInspectionEnabled);
        Assert.IsTrue(viewerPeek.Messages[0].PayloadRedacted);
        Assert.IsNull(viewerPeek.Messages[0].Payload);

        // HasMore = true when maxCount=1 and 2 messages match originalEndpoint=orders
        string hasMoreQuery = $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq?maxCount=1&originalEndpoint={OrdersEndpoint}";
        DeadLetterPeekResponse? hasMorePeek = await viewerClient.GetFromJsonAsync<DeadLetterPeekResponse>(hasMoreQuery, JsonWebOptions, ct);
        Assert.IsNotNull(hasMorePeek);
        Assert.AreEqual(1, hasMorePeek.Count);
        Assert.IsTrue(hasMorePeek.HasMore);
        Assert.IsGreaterThanOrEqualTo(2, hasMorePeek.ScannedCount);

        // PayloadReader and Admin receive unredacted payloads
        foreach (HttpClient privileged in new[] { payloadReaderClient, adminClient })
        {
            DeadLetterPeekResponse? privilegedPeek = await privileged.GetFromJsonAsync<DeadLetterPeekResponse>(query, JsonWebOptions, ct);
            Assert.IsNotNull(privilegedPeek);
            Assert.IsTrue(privilegedPeek.PayloadInspectionEnabled);
            Assert.IsFalse(privilegedPeek.Messages[0].PayloadRedacted);
            Assert.IsNotNull(privilegedPeek.Messages[0].Payload);
            Assert.Contains(SecretPayloadValue, privilegedPeek.Messages[0].Payload!.Value.GetRawText(), StringComparison.Ordinal);
        }

        // newerThanUtc > olderThanUtc -> 400 Bad Request ProblemDetails
        string invalidRangeQuery =
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq"
            + $"?newerThanUtc={Uri.EscapeDataString(BaseTime.AddHours(2).ToString("O"))}"
            + $"&olderThanUtc={Uri.EscapeDataString(BaseTime.AddHours(1).ToString("O"))}";
        using HttpResponseMessage rangeResp = await viewerClient.GetAsync(invalidRangeQuery, ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, rangeResp.StatusCode);
        Assert.AreEqual(ProblemJsonMediaType, rangeResp.Content.Headers.ContentType?.MediaType);
        ProblemDetails? problem = await rangeResp.Content.ReadFromJsonAsync<ProblemDetails>(JsonWebOptions, ct);
        Assert.IsNotNull(problem);
        Assert.AreEqual(StatusCodes.Status400BadRequest, problem.Status);

        // Invalid reason name -> 400 Bad Request
        using HttpResponseMessage invalidNameResp = await viewerClient.GetAsync(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq?reason=NotARealReason",
            ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, invalidNameResp.StatusCode);

        // Undefined numeric reason -> 400 Bad Request ProblemDetails
        using HttpResponseMessage invalidIntResp = await viewerClient.GetAsync(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq?reason=999",
            ct);
        Assert.AreEqual(HttpStatusCode.BadRequest, invalidIntResp.StatusCode);
        Assert.AreEqual(ProblemJsonMediaType, invalidIntResp.Content.Headers.ContentType?.MediaType);
    }

    /// <summary>
    /// Verifies selective Replay and Purge enforce <c>Viewer</c> (<c>403</c>), <c>Operator</c> (<c>200</c>),
    /// and <c>ReadOnlyMode = true</c> (<c>403</c>), including purging corrupt entries via <c>QueueEntryKeys</c>.
    /// </summary>
    [TestMethod]
    public async Task SelectiveReplayAndPurge_EnforceRbacAndReadOnlyMode()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            configureManagement: static mgmt =>
            {
                mgmt.EnablePayloadInspection = false;
                mgmt.ReadOnlyMode = false;
            },
            configureSecurity: ConfigureApiKeyAuth,
            ct: ct);

        using HttpClient viewerClient = CreateApiKeyClient(host.HttpAddress, ViewerKey);
        using HttpClient operatorClient = CreateApiKeyClient(host.HttpAddress, OperatorKey);

        var replayRequest = new DeadLetterReplayRequest(
            MaxCount: 10,
            MessageIds: [OrderRetryMsgId],
            TargetEndpoint: BillingEndpoint);
        var purgeRequest = new DeadLetterPurgeRequest(
            Confirm: true,
            MaxCount: 10,
            QueueEntryKeys: [new DeadLetterQueueEntryKey(CorruptConvHandle, CorruptSeqNumber)]);

        // Viewer is forbidden on both Replay and Purge
        using HttpResponseMessage viewerReplay = await viewerClient.PostAsJsonAsync(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq/replay",
            replayRequest,
            JsonWebOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.Forbidden, viewerReplay.StatusCode);

        using HttpResponseMessage viewerPurge = await SendDeleteJsonAsync(
            viewerClient,
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq",
            purgeRequest,
            ct);
        Assert.AreEqual(HttpStatusCode.Forbidden, viewerPurge.StatusCode);

        // Operator succeeds on selective Replay
        using HttpResponseMessage opReplay = await operatorClient.PostAsJsonAsync(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq/replay",
            replayRequest,
            JsonWebOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.OK, opReplay.StatusCode);
        DeadLetterReplayResponse? replayResult = await opReplay.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(JsonWebOptions, ct);
        Assert.IsNotNull(replayResult);
        Assert.AreEqual(1, replayResult.ReplayedCount);
        Assert.AreEqual(BillingEndpoint, replayResult.TargetEndpoint);
        Assert.AreEqual(4, replayResult.ScannedCount);
        Assert.AreEqual(3, replayResult.SkippedCount);

        // Re-peek to get the corrupt entry's current (conversationHandle, sequenceNumber) after replay requeue
        DeadLetterPeekResponse? afterReplayPeek = await operatorClient.GetFromJsonAsync<DeadLetterPeekResponse>(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq?maxCount=10&reason=DeserializationFailed",
            JsonWebOptions,
            ct);
        Assert.IsNotNull(afterReplayPeek);
        DeadLetterSummaryDto corruptRow = afterReplayPeek.Messages.Single(static m => m.MessageId is null);
        var updatedPurgeRequest = new DeadLetterPurgeRequest(
            Confirm: true,
            MaxCount: 10,
            QueueEntryKeys: [new DeadLetterQueueEntryKey(corruptRow.QueueConversationHandle, corruptRow.QueueMessageSequenceNumber)]);

        // Operator succeeds on selective Purge of corrupt row via queueEntryKeys
        using HttpResponseMessage opPurge = await SendDeleteJsonAsync(
            operatorClient,
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq",
            updatedPurgeRequest,
            ct);
        Assert.AreEqual(HttpStatusCode.OK, opPurge.StatusCode);
        DeadLetterPurgeResponse? purgeResult = await opPurge.Content.ReadFromJsonAsync<DeadLetterPurgeResponse>(JsonWebOptions, ct);
        Assert.IsNotNull(purgeResult);
        Assert.AreEqual(1, purgeResult.PurgedCount);
        Assert.AreEqual(3, purgeResult.ScannedCount);
        Assert.AreEqual(2, purgeResult.SkippedCount);

        // ReadOnlyMode = true blocks Operator mutations with 403 Forbidden
        await using TestManagementHost readOnlyHost = await TestManagementHost.StartAsync(
            configureManagement: static mgmt =>
            {
                mgmt.ReadOnlyMode = true;
            },
            configureSecurity: ConfigureApiKeyAuth,
            ct: ct);

        using HttpClient readOnlyOperator = CreateApiKeyClient(readOnlyHost.HttpAddress, OperatorKey);
        using HttpResponseMessage roReplay = await readOnlyOperator.PostAsJsonAsync(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq/replay",
            replayRequest,
            JsonWebOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.Forbidden, roReplay.StatusCode);

        using HttpResponseMessage roPurge = await SendDeleteJsonAsync(
            readOnlyOperator,
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq",
            purgeRequest,
            ct);
        Assert.AreEqual(HttpStatusCode.Forbidden, roPurge.StatusCode);
    }

    /// <summary>
    /// Verifies cookie-authenticated selective Replay and Purge reject requests missing
    /// <c>X-Requested-With: ServiceBrokerWebUi</c> with <c>403 Forbidden</c> and succeed when present.
    /// </summary>
    [TestMethod]
    public async Task SelectiveReplayAndPurge_CookieAuthWithoutCsrfHeader_ReturnsForbidden()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            configureManagement: static mgmt =>
            {
                mgmt.ReadOnlyMode = false;
            },
            configureSecurity: static security =>
            {
                security.Management.Mode = ManagementAuthMode.OpenIdConnect;
                security.Management.OpenIdConnect = new OpenIdConnectSecurityOptions
                {
                    Authority = "http://127.0.0.1:65535",
                    ClientId = "sb-w3-test-client",
                    RequireHttpsMetadata = false,
                    CookieName = OidcCookieName,
                };
            },
            ct: ct,
            mapTestCookieSignIn: true);

        using var handler = new HttpClientHandler { CookieContainer = new CookieContainer(), UseCookies = true };
        using var client = new HttpClient(handler) { BaseAddress = host.HttpAddress };

        using HttpResponseMessage signIn = await client.GetAsync("/__test/signin?roles=operator", ct);
        Assert.AreEqual(HttpStatusCode.OK, signIn.StatusCode);

        var replayRequest = new DeadLetterReplayRequest(MaxCount: 5, MessageIds: [OrderRetryMsgId]);
        var purgeRequest = new DeadLetterPurgeRequest(Confirm: true, MaxCount: 5, MessageIds: [BillingExpiredMsgId]);

        // Without CSRF header -> 403 Forbidden
        using HttpResponseMessage replayNoCsrf = await client.PostAsJsonAsync(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq/replay",
            replayRequest,
            JsonWebOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.Forbidden, replayNoCsrf.StatusCode);

        using HttpResponseMessage purgeNoCsrf = await SendDeleteJsonAsync(
            client,
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq",
            purgeRequest,
            ct);
        Assert.AreEqual(HttpStatusCode.Forbidden, purgeNoCsrf.StatusCode);

        // With X-Requested-With: ServiceBrokerWebUi -> 200 OK
        client.DefaultRequestHeaders.Add(
            ServiceBrokerServiceDefaults.ManagementCsrfHeaderName,
            ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue);

        using HttpResponseMessage replayWithCsrf = await client.PostAsJsonAsync(
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq/replay",
            replayRequest,
            JsonWebOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.OK, replayWithCsrf.StatusCode);

        using HttpResponseMessage purgeWithCsrf = await SendDeleteJsonAsync(
            client,
            $"/api/v1/endpoints/{SharedErrorsEndpoint}/dlq",
            purgeRequest,
            ct);
        Assert.AreEqual(HttpStatusCode.OK, purgeWithCsrf.StatusCode);
    }

    /// <summary>
    /// Verifies <see cref="ManagementAuditEndpointFilter"/> emits <c>EventId 6106</c> with sanitized targets
    /// for all Replay and Purge combinations, zero payload/secret leakage, and <c>MaxTargetLength = 128</c>.
    /// </summary>
    [TestMethod]
    public async Task ManagementAuditEndpointFilter_FormatsSanitizedTargetsWithinMaxLengthWithoutSecrets()
    {
        var securityOptions = Options.Create(new BrokerSecurityOptions
        {
            Management = { Mode = ManagementAuthMode.ApiKey },
        });
        var principalResolver = new BrokerPrincipalResolver(securityOptions);
        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.SetMinimumLevel(LogLevel.Information);
            b.AddProvider(loggerProvider);
        });
        var filter = new ManagementAuditEndpointFilter(
            securityOptions,
            principalResolver,
            loggerFactory.CreateLogger<ManagementAuditEndpointFilter>());

        string longTarget = new('a', 180);
        (string Method, string Action, string Endpoint, object Request, string ExpectedTarget)[] cases =
        [
            (HttpMethods.Post, "ReplayEndpointDlq", "orders", new DeadLetterReplayRequest(), "endpoint:orders"),
            (HttpMethods.Post, "ReplayEndpointDlq", "orders", new DeadLetterReplayRequest(Reason: DeadLetterReason.RetryExhausted), "endpoint:orders[filtered]"),
            (HttpMethods.Post, "ReplayEndpointDlq", "shared-errors", new DeadLetterReplayRequest(TargetEndpoint: "billing"), "endpoint:shared-errors->target:billing"),
            (HttpMethods.Post, "ReplayEndpointDlq", "shared-errors", new DeadLetterReplayRequest(MessageType: OrderCreatedUrn, TargetEndpoint: "billing"), "endpoint:shared-errors->target:billing[filtered]"),
            (HttpMethods.Delete, "PurgeEndpointDlq", "orders", new DeadLetterPurgeRequest(Confirm: true), "endpoint:orders"),
            (HttpMethods.Delete, "PurgeEndpointDlq", "orders", new DeadLetterPurgeRequest(Confirm: true, QueueEntryKeys: [new DeadLetterQueueEntryKey(CorruptConvHandle, 7)]), "endpoint:orders[filtered]"),
            (HttpMethods.Post, "ReplayEndpointDlq", "orders", new DeadLetterReplayRequest(MessageType: "urn:secret-header-value", TargetEndpoint: $"{longTarget}\r\nInjected:1"), ($"endpoint:orders->target:{longTarget}")[..128]),
        ];

        foreach ((string method, string action, string endpoint, object request, string expectedTarget) in cases)
        {
            loggerProvider.Clear();
            var httpContext = new DefaultHttpContext
            {
                User = new ClaimsPrincipal(new ClaimsIdentity(
                    [new Claim(ClaimTypes.NameIdentifier, "ops-alice")],
                    BrokerSecuritySchemes.ManagementApiKey)),
            };
            httpContext.Request.Method = method;
            httpContext.Request.Path = $"/api/v1/endpoints/{endpoint}/dlq";
            httpContext.Request.RouteValues["name"] = endpoint;
            httpContext.SetEndpoint(new Endpoint(
                static _ => Task.CompletedTask,
                new EndpointMetadataCollection(new EndpointNameMetadata(action)),
                action));

            await filter.InvokeAsync(
                new DefaultEndpointFilterInvocationContext(httpContext, endpoint, request),
                static _ => ValueTask.FromResult<object?>(Results.Ok()));

            LogRecord record = loggerProvider.Entries.Single(static e =>
                e.EventId == ServiceBrokerLogEventIds.ManagementAuditOperationExecuted);
            Assert.Contains($"target='{expectedTarget}'", record.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-header-value", record.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("\r", record.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("\n", record.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("Injected:1", record.Message, StringComparison.Ordinal);

            int start = record.Message.IndexOf("target='", StringComparison.Ordinal) + "target='".Length;
            int end = record.Message.IndexOf('\'', start);
            int loggedTargetLength = end - start;
            Assert.IsLessThanOrEqualTo(128, loggedTargetLength);
        }
    }

    /// <summary>
    /// Verifies <c>monitoring.html</c> contains zero inline <c>on*=</c> event handlers, serves a valid
    /// SHA-256 <c>script-src</c> CSP without <c>'unsafe-inline'</c>, and declares all Wave 3 DLQ element IDs.
    /// </summary>
    [TestMethod]
    public async Task MonitoringWebUi_EnforcesStrictScriptHashCspZeroInlineHandlersAndWave3DlqElements()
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
        using HttpResponseMessage response = await http.GetAsync("/", ct);
        Assert.AreEqual(HttpStatusCode.OK, response.StatusCode);

        string html = Encoding.UTF8.GetString(await response.Content.ReadAsByteArrayAsync(ct));
        Assert.DoesNotContain("onclick=", html, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("onchange=", html, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("oninput=", html, StringComparison.OrdinalIgnoreCase);
        Assert.IsFalse(InlineEventHandlerRegex().IsMatch(html), "monitoring.html must contain zero inline on*= attributes.");

        string scriptInner = ExtractSingleInlineScript(html);
        string expectedHash = Convert.ToBase64String(SHA256.HashData(Encoding.UTF8.GetBytes(scriptInner)));
        string csp = response.Headers.GetValues("Content-Security-Policy").Single();
        string scriptSrc = csp
            .Split(';', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
            .Single(static d => d.StartsWith("script-src ", StringComparison.Ordinal));
        Assert.AreEqual($"script-src 'self' 'sha256-{expectedHash}'", scriptSrc);
        Assert.DoesNotContain("'unsafe-inline'", scriptSrc, StringComparison.OrdinalIgnoreCase);

        string[] requiredIds =
        [
            "id=\"dlqFilterBar\"",
            "id=\"dlqFilterMessageType\"",
            "id=\"dlqFilterReason\"",
            "id=\"dlqFilterOriginalEndpoint\"",
            "id=\"dlqFilterNewerThan\"",
            "id=\"dlqFilterOlderThan\"",
            "id=\"btnApplyDlqFilters\"",
            "id=\"btnClearDlqFilters\"",
            "id=\"dlqTargetEndpoint\"",
            "id=\"dlqSelectAll\"",
            "id=\"btnReplaySelected\"",
            "id=\"btnPurgeSelected\"",
            "id=\"btnReplayAll\"",
            "id=\"btnPurgeDlq\"",
            "id=\"dlqActionNotice\"",
            "dlq-row-select",
            "data-message-id=",
            "data-conv-handle=",
            "data-seq=",
            "deadLetterEndpoint",
            "originalEndpoint",
            "(corrupt)",
        ];

        foreach (string token in requiredIds)
        {
            Assert.Contains(token, html, StringComparison.Ordinal);
        }

        // Also assert embedded resource directly matches pure LF and single script block
        byte[] embeddedBytes = LoadEmbeddedHtmlBytes();
        bool hasUtf8Bom = embeddedBytes.Length >= 3 && embeddedBytes[0] == 0xEF && embeddedBytes[1] == 0xBB && embeddedBytes[2] == 0xBF;
        Assert.IsFalse(hasUtf8Bom, "monitoring.html must be UTF-8 without BOM.");
        string embeddedHtml = Encoding.UTF8.GetString(embeddedBytes);
        Assert.DoesNotContain("\r", embeddedHtml, StringComparison.Ordinal);
        Assert.IsTrue(embeddedHtml.EndsWith('\n'), "monitoring.html must end with a trailing LF.");

        await app.StopAsync(ct);
    }

    [TestMethod]
    public async Task MonitoringWebUi_FormatReplayNotice_IncludesMissingTargetCountAndEndpointNames()
    {
        string html = Encoding.UTF8.GetString(LoadEmbeddedHtmlBytes());
        Assert.Contains("skippedMissingTargetCount", html, StringComparison.Ordinal);
        Assert.Contains("missingTargetEndpoints", html, StringComparison.Ordinal);

        string scriptInner = ExtractSingleInlineScript(html);
        int fnStart = scriptInner.IndexOf("function formatReplayNotice(d)", StringComparison.Ordinal);
        Assert.IsGreaterThanOrEqualTo(0, fnStart, "Expected formatReplayNotice(d) in monitoring.html.");
        int fnEnd = scriptInner.IndexOf("\n    }", fnStart, StringComparison.Ordinal);
        Assert.IsGreaterThan(fnStart, fnEnd, "Expected closing brace for formatReplayNotice(d).");
        string fnSource = scriptInner[fnStart..(fnEnd + 6)];

        string js =
            fnSource
            + "\nconst assert = require('node:assert/strict');"
            + "\nassert.equal(formatReplayNotice({ replayedCount: 2, skippedCount: 1, skippedUnparseableCount: 1, scannedCount: 3 }), 'Replayed 2 message(s), skipped 1 (1 unparseable), scanned 3.');"
            + "\nassert.equal(formatReplayNotice({ replayedCount: 3, skippedCount: 3, skippedUnparseableCount: 0, scannedCount: 6, skippedMissingTargetCount: 3, missingTargetEndpoints: ['gone'] }), 'Replayed 3 message(s), skipped 3 (0 unparseable, 3 missing target: gone), scanned 6.');"
            + "\nassert.equal(formatReplayNotice({ replayedCount: 1, skippedCount: 2, skippedUnparseableCount: 0, scannedCount: 3, skippedMissingTargetCount: 2, missingTargetEndpoints: [] }), 'Replayed 1 message(s), skipped 2 (0 unparseable, 2 missing target), scanned 3.');";

        var psi = new System.Diagnostics.ProcessStartInfo("node")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        psi.ArgumentList.Add("-e");
        psi.ArgumentList.Add(js);

        using System.Diagnostics.Process proc = System.Diagnostics.Process.Start(psi)
            ?? throw new InvalidOperationException("Failed to start node process.");
        string stderr = await proc.StandardError.ReadToEndAsync(TestContext.CancellationToken);
        await proc.WaitForExitAsync(TestContext.CancellationToken);
        Assert.AreEqual(0, proc.ExitCode, $"Node verification failed: {stderr}");
    }

    private static void ConfigureApiKeyAuth(BrokerSecurityOptions security)
    {
        security.Management.Mode = ManagementAuthMode.ApiKey;
        security.Management.ApiKeys =
        [
            new ApiKeyCredentialOptions { Principal = "viewer-user", KeySha256 = Sha256Hex(ViewerKey), Roles = ["viewer"], Enabled = true },
            new ApiKeyCredentialOptions { Principal = "payload-user", KeySha256 = Sha256Hex(PayloadReaderKey), Roles = ["viewer", "payload-reader"], Enabled = true },
            new ApiKeyCredentialOptions { Principal = "ops-user", KeySha256 = Sha256Hex(OperatorKey), Roles = ["operator"], Enabled = true },
            new ApiKeyCredentialOptions { Principal = "admin-user", KeySha256 = Sha256Hex(AdminKey), Roles = ["admin"], Enabled = true },
        ];
    }

    private static HttpClient CreateApiKeyClient(Uri baseAddress, string apiKey)
    {
        var client = new HttpClient { BaseAddress = baseAddress };
        client.DefaultRequestHeaders.Add(BrokerSecurityHeaders.ManagementApiKeyHeaderName, apiKey);
        return client;
    }

    private static Task<HttpResponseMessage> SendDeleteJsonAsync<TBody>(
        HttpClient client,
        string path,
        TBody body,
        CancellationToken ct)
    {
        var request = new HttpRequestMessage(HttpMethod.Delete, path)
        {
            Content = JsonContent.Create(body, options: JsonWebOptions),
        };
        return client.SendAsync(request, ct);
    }

    private static string Sha256Hex(string input) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));

    private static byte[] LoadEmbeddedHtmlBytes()
    {
        using Stream stream = typeof(MonitoringWebUiEndpoints).Assembly.GetManifestResourceStream(WebUiResourceName)
            ?? throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' was not found.");
        using var memory = new MemoryStream();
        stream.CopyTo(memory);
        return memory.ToArray();
    }

    private static string ExtractSingleInlineScript(string html)
    {
        int openIndex = html.IndexOf(ScriptOpenTag, StringComparison.Ordinal);
        Assert.IsGreaterThanOrEqualTo(0, openIndex);
        int start = openIndex + ScriptOpenTag.Length;
        Assert.AreEqual(-1, html.IndexOf(ScriptOpenTag, start, StringComparison.Ordinal));
        int closeIndex = html.IndexOf(ScriptCloseTag, start, StringComparison.Ordinal);
        Assert.IsGreaterThan(start, closeIndex);
        Assert.AreEqual(-1, html.IndexOf(ScriptCloseTag, closeIndex + ScriptCloseTag.Length, StringComparison.Ordinal));
        return html[start..closeIndex];
    }

    private static List<DeadLetterQueueEntry> CreateSeedEntries(string dlqMessageTypeUri, string servicePrefix)
    {
        return
        [
            CreateEnvelopeEntry(
                Guid.Parse("20000000-0000-0000-0000-000000000001"),
                1,
                dlqMessageTypeUri,
                OrderRetryMsgId,
                OrderCreatedUrn,
                OrdersEndpoint,
                servicePrefix,
                DeadLetterReason.RetryExhausted,
                BaseTime),
            CreateEnvelopeEntry(
                Guid.Parse("20000000-0000-0000-0000-000000000002"),
                2,
                dlqMessageTypeUri,
                BillingExpiredMsgId,
                BillingFailedUrn,
                BillingEndpoint,
                servicePrefix,
                DeadLetterReason.MessageExpired,
                BaseTime.AddMinutes(-30)),
            CreateEnvelopeEntry(
                Guid.Parse("20000000-0000-0000-0000-000000000003"),
                3,
                dlqMessageTypeUri,
                OrderNonRetryMsgId,
                OrderCreatedUrn,
                OrdersEndpoint,
                servicePrefix,
                DeadLetterReason.NonRetryableException,
                BaseTime.AddMinutes(30)),
            new DeadLetterQueueEntry(
                CorruptConvHandle,
                CorruptSeqNumber,
                dlqMessageTypeUri,
                Encoding.UTF8.GetBytes("{not-valid-json")),
        ];
    }

    private static DeadLetterQueueEntry CreateEnvelopeEntry(
        Guid conversationHandle,
        long sequenceNumber,
        string dlqMessageTypeUri,
        Guid messageId,
        string messageType,
        string originalEndpoint,
        string servicePrefix,
        DeadLetterReason reason,
        DateTimeOffset deadLetteredAt)
    {
        var original = new MessageEnvelope
        {
            MessageId = messageId,
            MessageType = messageType,
            MessageTypes = [messageType],
            SentAt = deadLetteredAt.AddMinutes(-1),
            SourceService = originalEndpoint,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = "Bearer hidden-token",
            },
            ContentType = SystemTextJsonMessageSerializer.DefaultContentType,
            Payload = JsonSerializer.SerializeToElement(new { card = SecretPayloadValue }),
        };

        var dlqEnvelope = new DeadLetterEnvelope(
            DlqVersion: DeadLetterEnvelope.CurrentVersion,
            DeadLetteredAt: deadLetteredAt,
            Reason: reason,
            OriginalEndpoint: originalEndpoint,
            OriginalService: TopologyModel.FormatEndpointServiceUri(servicePrefix, originalEndpoint),
            OriginalConversationHandle: conversationHandle,
            OriginalMessageSequenceNumber: sequenceNumber,
            Fault: new FaultMetadata("System.InvalidOperationException", "boom", null, 3, 1, "host-1"),
            OriginalEnvelope: original,
            RawBodyBase64: Convert.ToBase64String(Encoding.UTF8.GetBytes($"{{\"card\":\"{SecretPayloadValue}\"}}")));

        byte[] body = JsonSerializer.SerializeToUtf8Bytes(dlqEnvelope, DlqJsonOptions);
        return new DeadLetterQueueEntry(conversationHandle, sequenceNumber, dlqMessageTypeUri, body);
    }

    [GeneratedRegex(@"\bon[a-z]+\s*=", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex InlineEventHandlerRegex();

    private sealed record LogRecord(int EventId, LogLevel Level, string Message);

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        private readonly ConcurrentQueue<LogRecord> _entries = new();

        public LogRecord[] Entries => [.. _entries];

        public void Clear() => _entries.Clear();

        public ILogger CreateLogger(string categoryName) => new CapturingLogger(_entries);

        public void Dispose()
        {
        }

        private sealed class CapturingLogger(ConcurrentQueue<LogRecord> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue(new LogRecord(eventId.Id, logLevel, formatter(state, exception)));
        }
    }

    private sealed class TestManagementHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private TestManagementHost(WebApplication app, Uri httpAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
        }

        public Uri HttpAddress { get; }

        public static async Task<TestManagementHost> StartAsync(
            Action<ManagementOptions> configureManagement,
            Action<BrokerSecurityOptions> configureSecurity,
            CancellationToken ct,
            bool mapTestCookieSignIn = false)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Error);
            builder.WebHost.ConfigureKestrel(static kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
            });

            builder.Services.AddDataProtection().UseEphemeralDataProtectionProvider();
            builder.Services.AddServiceBrokerService(
                static opt =>
                {
                    opt.ConnectionString = "Server=localhost;Database=Wave3Unused;Integrated Security=true;TrustServerCertificate=true;";
                    opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                    opt.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(BillingEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(SharedErrorsEndpoint));
                },
                configureManagement,
                configureSecurity);

            RemoveHostedService<InitiatorBusCleanerWorker>(builder.Services);
            RemoveHostedService<DelayedRetryWorker>(builder.Services);
            RemoveHostedService<ScheduledMessageWorker>(builder.Services);
            RemoveHostedService<ReplyEndpointManager>(builder.Services);

            var topologyOptions = new TopologyOptions
            {
                SchemaName = "sb",
                ServicePrefix = "//servicebroker.net",
            };
            topologyOptions.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint, DeadLetterEndpoint: SharedErrorsEndpoint));
            topologyOptions.Endpoints.Add(new EndpointTopologyDefinition(BillingEndpoint));
            topologyOptions.Endpoints.Add(new EndpointTopologyDefinition(SharedErrorsEndpoint));
            TopologyModel model = TopologyModel.Build(topologyOptions);

            var store = new InMemoryDeadLetterHarness(CreateSeedEntries(model.DlqMessageTypeUri, model.ServicePrefix));
            builder.Services.Replace(ServiceDescriptor.Singleton<ITopologyStateProvider>(new StubTopologyStateProvider(model)));
            builder.Services.Replace(ServiceDescriptor.Singleton<IDeadLetterQueueStore>(store));
            builder.Services.Replace(ServiceDescriptor.Singleton<ITemporaryEndpointStore, StubTemporaryEndpointStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IServiceBrokerTransport>(store));
            builder.Services.Replace(ServiceDescriptor.Singleton<IBrokerTransactionFactory>(new StubTransactionFactory(store)));
            builder.Services.Replace(ServiceDescriptor.Singleton<IDialogPool>(new StubDialogPool(store)));
            builder.Services.Replace(ServiceDescriptor.Singleton<IBrokerMessageDispatcher, StubDispatcher>());

            WebApplication app = builder.Build();
            app.UseServiceBrokerManagementSecurity();

            if (mapTestCookieSignIn)
            {
                app.MapGet("/__test/signin", async (HttpContext ctx, string? roles) =>
                {
                    var claims = new List<Claim> { new(ClaimTypes.NameIdentifier, "cookie-ops") };
                    if (!string.IsNullOrWhiteSpace(roles))
                    {
                        foreach (string role in roles.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                        {
                            claims.Add(new Claim(ClaimTypes.Role, role));
                        }
                    }

                    var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, BrokerSecuritySchemes.ManagementCookie));
                    await ctx.SignInAsync(BrokerSecuritySchemes.ManagementCookie, principal).ConfigureAwait(false);
                    return Results.Ok();
                }).AllowAnonymous();
            }

            app.MapServiceBrokerManagementApi();
            app.MapServiceBrokerWebUi();

            await app.StartAsync(ct).ConfigureAwait(false);
            string address = app.Services.GetRequiredService<IServer>().Features
                .Get<IServerAddressesFeature>()!.Addresses.Single();
            return new TestManagementHost(app, new Uri(address));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }

        private static void RemoveHostedService<THostedService>(IServiceCollection services)
        {
            for (int i = services.Count - 1; i >= 0; i--)
            {
                ServiceDescriptor d = services[i];
                if (d.ServiceType == typeof(IHostedService)
                    && (d.ImplementationType == typeof(THostedService)
                        || d.ImplementationFactory?.Method.ReturnType == typeof(THostedService)))
                {
                    services.RemoveAt(i);
                }
            }
        }
    }

    private sealed class InMemoryDeadLetterHarness(List<DeadLetterQueueEntry> seed)
        : IDeadLetterQueueStore, IServiceBrokerTransport
    {
        private readonly object _gate = new();
        private readonly List<DeadLetterQueueEntry> _committed = [.. seed];
        private List<DeadLetterQueueEntry>? _pending;
        private long _nextSequence = 1000;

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
            lock (_gate)
            {
                var matches = new List<DeadLetterQueueEntry>();
                int scanned = 0;
                long bytes = 0;
                bool hasMore = false;

                for (int i = 0; i < _committed.Count; i++)
                {
                    DeadLetterQueueEntry entry = _committed[i];
                    if (scanned >= maxScanCount)
                    {
                        hasMore = true;
                        break;
                    }

                    long entryBytes = entry.MessageBody.Length;
                    if (scanned > 0 && (entryBytes > maxScanBytes || bytes > maxScanBytes - entryBytes))
                    {
                        hasMore = true;
                        break;
                    }

                    scanned++;
                    bytes += entryBytes;

                    if (predicate is null || predicate(entry))
                    {
                        if (matches.Count < maxMatches)
                        {
                            matches.Add(entry);
                        }
                        else
                        {
                            hasMore = true;
                            break;
                        }
                    }
                }

                return Task.FromResult(new DeadLetterPeekBatch(matches, scanned, hasMore));
            }
        }

        public Task<bool> ServiceExistsAsync(
            IBrokerTransactionContext transaction,
            string serviceUri,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public void BeginTransaction()
        {
            lock (_gate)
            {
                _pending = [.. _committed];
            }
        }

        public void Commit()
        {
            lock (_gate)
            {
                if (_pending is not null)
                {
                    _committed.Clear();
                    _committed.AddRange(_pending);
                    _pending = null;
                }
            }
        }

        public void Rollback()
        {
            lock (_gate)
            {
                _pending = null;
            }
        }

        public void RequeueRaw(string messageTypeUri, ReadOnlyMemory<byte> body)
        {
            lock (_gate)
            {
                List<DeadLetterQueueEntry> active = _pending ?? _committed;
                active.Add(new DeadLetterQueueEntry(Guid.NewGuid(), _nextSequence++, messageTypeUri, body.ToArray()));
            }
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
            Task.FromResult(Guid.NewGuid());

        public Task SendAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendMulticastAsync(
            IBrokerTransactionContext transaction,
            IReadOnlyList<Guid> conversationHandles,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string queueName,
            int batchSize,
            int waitTimeoutMs,
            CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                List<DeadLetterQueueEntry> active = _pending ?? _committed;
                int take = Math.Min(batchSize, active.Count);
                if (take == 0)
                {
                    return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
                }

                var result = new List<ReceivedBrokerMessage>(take);
                for (int i = 0; i < take; i++)
                {
                    DeadLetterQueueEntry entry = active[i];
                    result.Add(new ReceivedBrokerMessage(
                        ConversationGroupId: Guid.Empty,
                        ConversationHandle: entry.ConversationHandle,
                        MessageSequenceNumber: entry.MessageSequenceNumber,
                        MessageTypeName: entry.MessageTypeName,
                        MessageBody: entry.MessageBody,
                        ServiceName: queueName,
                        ContractName: "//servicebroker.net/contracts/dlq",
                        QueuingOrder: entry.MessageSequenceNumber));
                }

                active.RemoveRange(0, take);
                return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>(result);
            }
        }

        public Task EndConversationAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int? errorCode = null,
            string? errorDescription = null,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task BeginConversationTimerAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int timeoutSeconds,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class StubTopologyStateProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "wave3-instance";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName)
        {
            endpointName = null;
            return false;
        }
    }

    private sealed class StubTransactionFactory(InMemoryDeadLetterHarness harness) : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default)
        {
            harness.BeginTransaction();
            return ValueTask.FromResult<IBrokerTransactionContext>(new StubTransactionContext(harness));
        }

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            BeginTransactionAsync(cancellationToken);

        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            await using IBrokerTransactionContext tx = await BeginAutonomousTransactionAsync(cancellationToken).ConfigureAwait(false);
            await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            await using IBrokerTransactionContext tx = await BeginAutonomousTransactionAsync(cancellationToken).ConfigureAwait(false);
            TResult result = await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return result;
        }
    }

    private sealed class StubTransactionContext(InMemoryDeadLetterHarness harness) : IBrokerTransactionContext
    {
        private bool _completed;

        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            _completed = true;
            harness.Commit();
            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            _completed = true;
            harness.Rollback();
            return Task.CompletedTask;
        }

        public Task SafeRollbackAsync()
        {
            if (!_completed)
            {
                _completed = true;
                harness.Rollback();
            }

            return Task.CompletedTask;
        }

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public ValueTask DisposeAsync()
        {
            if (!_completed)
            {
                harness.Rollback();
            }

            return ValueTask.CompletedTask;
        }
    }

    private sealed class StubDialogPool(InMemoryDeadLetterHarness harness) : IDialogPool
    {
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
            harness.RequeueRaw(messageTypeUri, messageBody);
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

    private sealed class StubDispatcher : IBrokerMessageDispatcher
    {
        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
    }

    private sealed class StubTemporaryEndpointStore : ITemporaryEndpointStore
    {
        public Task<TemporaryEndpointRegistrationResult> RegisterOrRenewAsync(string schemaName, TemporaryEndpointRecord record, int maxTemporaryEndpoints, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<bool> TryRenewLeaseAsync(string schemaName, string endpointName, string ownerInstanceId, string? ownerPrincipalId, DateTimeOffset lastHeartbeatUtc, DateTimeOffset expiresAtUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<bool> MarkDrainingAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<bool> DeleteAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<TemporaryEndpointRecord?> GetByNameAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult<TemporaryEndpointRecord?>(null);

        public Task<IReadOnlyList<TemporaryEndpointRecord>> ListAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TemporaryEndpointRecord>>([]);

        public Task<IReadOnlyList<TemporaryEndpointRecord>> ListExpiredOrDrainingAsync(string schemaName, DateTimeOffset nowUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TemporaryEndpointRecord>>([]);

        public Task ExecuteProvisioningStatementsAsync(ITopologyModel model, EndpointTopologyModel endpoint, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task DrainAndEndConversationsAsync(string schemaName, TemporaryEndpointRecord record, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<bool?> TryGetQueuePoisonHandlingAsync(string schemaName, string queueName, CancellationToken cancellationToken = default) =>
            Task.FromResult<bool?>(null);

        public Task<bool> TryReconcileQueuePoisonHandlingAsync(string schemaName, string queueName, bool expectedEnabled, Action<bool>? onDeferredAltered = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(expectedEnabled);

        public Task<bool> TryDropObjectsAsync(string schemaName, TemporaryEndpointRecord record, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }
}
