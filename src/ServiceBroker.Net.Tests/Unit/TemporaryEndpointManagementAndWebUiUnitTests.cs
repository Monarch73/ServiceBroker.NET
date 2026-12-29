using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Service.WebUi;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests covering Wave 3 management diagnostics merging, DLQ-less temporary endpoint guards,
/// HTTP 404 exception mapping, and <c>monitoring.html</c> ephemeral separation and strict CSP hygiene.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed partial class TemporaryEndpointManagementAndWebUiUnitTests
{
    private const string SchemaName = "sb";
    private const string ServicePrefix = "//servicebroker.net";
    private const string DurableOrders = "orders";
    private const string DurableAlpha = "alpha";
    private const string TempNoDlqSlug = "tmp-cache-sync-aaaa1111bbbb";
    private const string TempWithDlqSlug = "tmp-audit-fanout-cccc2222dddd";
    private const string WebUiResourceName = "ServiceBroker.Net.Service.WebUi.monitoring.html";
    private const string ScriptOpenTag = "<script>";
    private const string ScriptCloseTag = "</script>";

    private static readonly DateTimeOffset BaseTime = new(2026, 7, 1, 10, 0, 0, TimeSpan.Zero);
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
    /// Verifies <see cref="PipelineDiagnosticsService.GetOverviewAsync(CancellationToken)"/> merges temporary
    /// endpoints with expected metadata and depths, sorts durable before temporary deterministically by name,
    /// and never misclassifies ephemeral queues as discovered durable endpoints.
    /// </summary>
    [TestMethod]
    public async Task PipelineDiagnosticsService_GetOverviewAsync_MergesSortsAndPreventsDiscoveredMisclassification()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildDurableModel(DurableOrders, DurableAlpha);

        string tempNoDlqQueue = TopologyModel.FormatEndpointQueueName(TempNoDlqSlug);
        string tempNoDlqService = TopologyModel.FormatEndpointServiceUri(ServicePrefix, TempNoDlqSlug);
        string tempWithDlqQueue = TopologyModel.FormatEndpointQueueName(TempWithDlqSlug);
        string tempWithDlqService = TopologyModel.FormatEndpointServiceUri(ServicePrefix, TempWithDlqSlug);
        string tempWithDlqDlqQueue = TopologyModel.FormatEndpointDeadLetterQueueName(TempWithDlqSlug);
        string tempWithDlqDlqService = TopologyModel.FormatEndpointDeadLetterServiceUri(ServicePrefix, TempWithDlqSlug);

        string discoveredDurableQueue = TopologyModel.FormatEndpointQueueName("billing");
        string discoveredDurableService = TopologyModel.FormatEndpointServiceUri(ServicePrefix, "billing");

        var tempRecords = new List<TemporaryEndpointRecord>
        {
            new(
                EndpointName: TempWithDlqSlug,
                QueueName: tempWithDlqQueue,
                ServiceName: tempWithDlqService,
                DeadLetterQueueName: tempWithDlqDlqQueue,
                DeadLetterServiceName: tempWithDlqDlqService,
                OwnerInstanceId: "pod-audit-2",
                OwnerPrincipalId: "svc-audit",
                ApplicationName: "audit-worker",
                OrphanTtlSeconds: 300,
                State: (byte)TemporaryEndpointState.Active,
                CreatedAtUtc: BaseTime.AddMinutes(-5),
                LastHeartbeatUtc: BaseTime.AddMinutes(-1),
                ExpiresAtUtc: BaseTime.AddMinutes(4)),
            new(
                EndpointName: TempNoDlqSlug,
                QueueName: tempNoDlqQueue,
                ServiceName: tempNoDlqService,
                DeadLetterQueueName: null,
                DeadLetterServiceName: null,
                OwnerInstanceId: "pod-cache-1",
                OwnerPrincipalId: "svc-catalog",
                ApplicationName: "catalog-api",
                OrphanTtlSeconds: 180,
                State: (byte)TemporaryEndpointState.Active,
                CreatedAtUtc: BaseTime.AddMinutes(-2),
                LastHeartbeatUtc: BaseTime,
                ExpiresAtUtc: BaseTime.AddMinutes(3)),
        };

        var queueStats = new Dictionary<string, (bool IsReceiveEnabled, long RowCount)>(StringComparer.OrdinalIgnoreCase)
        {
            [TopologyModel.FormatEndpointQueueName(DurableOrders)] = (true, 11),
            [TopologyModel.FormatEndpointQueueName(DurableAlpha)] = (true, 2),
            [discoveredDurableQueue] = (true, 7),
            [tempNoDlqQueue] = (true, 5),
            [tempWithDlqQueue] = (true, 9),
            [tempWithDlqDlqQueue] = (true, 3),
        };
        var queueServiceUris = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [discoveredDurableQueue] = discoveredDurableService,
            [tempNoDlqQueue] = tempNoDlqService,
            [tempWithDlqQueue] = tempWithDlqService,
        };

        var catalogSnapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: queueStats,
            QueueServiceUris: queueServiceUris,
            ConversationStates: [],
            TransmissionErrors: []);

        var service = new PipelineDiagnosticsService(
            new StubTopologyStateProvider(model),
            new StubCatalogStore(catalogSnapshot),
            new StubScheduledMessageStore(),
            new StubSubscriptionRegistry(),
            new StubReceiveDiagnostics(),
            Options.Create(new ManagementOptions()),
            new FixedTimeProvider(BaseTime),
            routingResolver: null,
            temporaryEndpointStore: new StubTemporaryEndpointStore(tempRecords));

        PipelineOverviewDto overview = await service.GetOverviewAsync(ct);

        Assert.HasCount(5, overview.Endpoints);

        // Durable endpoints preserve configured-then-discovered ordering (TopologyModel sorts configured endpoints), followed by temporary endpoints sorted by name.
        CollectionAssert.AreEqual(
            new[] { DurableAlpha, DurableOrders, "billing", TempWithDlqSlug, TempNoDlqSlug },
            overview.Endpoints.Select(static e => e.EndpointName).ToArray());

        Assert.IsTrue(overview.Endpoints.Take(3).All(static e => !e.IsTemporary));
        Assert.IsTrue(overview.Endpoints.Skip(3).All(static e => e.IsTemporary));

        EndpointDiagnosticsDto noDlqDto = overview.Endpoints.Single(static e => e.EndpointName == TempNoDlqSlug);
        Assert.IsTrue(noDlqDto.IsTemporary);
        Assert.IsFalse(noDlqDto.HasDeadLetterQueue);
        Assert.AreEqual("pod-cache-1", noDlqDto.OwnerInstanceId);
        Assert.AreEqual(BaseTime.AddMinutes(3), noDlqDto.ExpiresAtUtc);
        Assert.AreEqual(5L, noDlqDto.QueueDepth);
        Assert.AreEqual(0L, noDlqDto.DeadLetterDepth);
        Assert.AreEqual(string.Empty, noDlqDto.DeadLetterQueueName);
        Assert.AreEqual(string.Empty, noDlqDto.DeadLetterServiceUri);

        EndpointDiagnosticsDto withDlqDto = overview.Endpoints.Single(static e => e.EndpointName == TempWithDlqSlug);
        Assert.IsTrue(withDlqDto.IsTemporary);
        Assert.IsTrue(withDlqDto.HasDeadLetterQueue);
        Assert.AreEqual("pod-audit-2", withDlqDto.OwnerInstanceId);
        Assert.AreEqual(BaseTime.AddMinutes(4), withDlqDto.ExpiresAtUtc);
        Assert.AreEqual(9L, withDlqDto.QueueDepth);
        Assert.AreEqual(3L, withDlqDto.DeadLetterDepth);
        Assert.AreEqual(tempWithDlqDlqQueue, withDlqDto.DeadLetterQueueName);
        Assert.AreEqual(tempWithDlqDlqService, withDlqDto.DeadLetterServiceUri);
    }

    /// <summary>
    /// Verifies <see cref="PipelineDiagnosticsService.GetOverviewAsync(CancellationToken)"/> preserves
    /// durable diagnostics cleanly when no <see cref="ITemporaryEndpointStore"/> is supplied.
    /// </summary>
    [TestMethod]
    public async Task PipelineDiagnosticsService_WhenTemporaryStoreIsNull_ReturnsDurableEndpointsOnly()
    {
        TopologyModel model = BuildDurableModel(DurableOrders);
        var snapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool IsReceiveEnabled, long RowCount)>(StringComparer.OrdinalIgnoreCase)
            {
                [TopologyModel.FormatEndpointQueueName(DurableOrders)] = (true, 4),
            },
            QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            ConversationStates: [],
            TransmissionErrors: []);

        var service = new PipelineDiagnosticsService(
            new StubTopologyStateProvider(model),
            new StubCatalogStore(snapshot),
            new StubScheduledMessageStore(),
            new StubSubscriptionRegistry(),
            new StubReceiveDiagnostics());

        PipelineOverviewDto overview = await service.GetOverviewAsync(TestContext.CancellationToken);

        Assert.HasCount(1, overview.Endpoints);
        Assert.IsFalse(overview.Endpoints[0].IsTemporary);
        Assert.IsTrue(overview.Endpoints[0].HasDeadLetterQueue);
        Assert.AreEqual(4L, overview.Endpoints[0].QueueDepth);
    }

    /// <summary>
    /// Verifies <see cref="DeadLetterManagementService"/> throws <see cref="ManagementResourceNotFoundException"/>
    /// for peek, replay, and purge on DLQ-less temporary endpoints, and that <see cref="ManagementApiExceptionFilter"/>
    /// translates the exception to HTTP <c>404 Not Found</c>.
    /// </summary>
    [TestMethod]
    public async Task DeadLetterManagementService_TemporaryEndpointWithoutDlq_ThrowsNotFoundMappedTo404()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildDurableModel(DurableOrders);
        var tempNoDlq = new TemporaryEndpointRecord(
            EndpointName: TempNoDlqSlug,
            QueueName: TopologyModel.FormatEndpointQueueName(TempNoDlqSlug),
            ServiceName: TopologyModel.FormatEndpointServiceUri(ServicePrefix, TempNoDlqSlug),
            DeadLetterQueueName: null,
            DeadLetterServiceName: null,
            OwnerInstanceId: "pod-cache-1",
            OwnerPrincipalId: null,
            ApplicationName: "catalog-api",
            OrphanTtlSeconds: 300,
            State: (byte)TemporaryEndpointState.Active,
            CreatedAtUtc: BaseTime,
            LastHeartbeatUtc: BaseTime,
            ExpiresAtUtc: BaseTime.AddMinutes(5));

        var dlqStore = new StubDeadLetterQueueStore([]);
        var service = CreateDeadLetterService(model, dlqStore, new StubTemporaryEndpointStore([tempNoDlq]));

        ManagementResourceNotFoundException peekEx = await Assert.ThrowsExactlyAsync<ManagementResourceNotFoundException>(
            () => service.PeekDeadLettersAsync(TempNoDlqSlug, maxCount: 10, cancellationToken: ct));
        Assert.Contains("disabled", peekEx.Message, StringComparison.OrdinalIgnoreCase);

        ManagementResourceNotFoundException replayEx = await Assert.ThrowsExactlyAsync<ManagementResourceNotFoundException>(
            () => service.ReplayDeadLettersAsync(TempNoDlqSlug, new DeadLetterReplayRequest(MaxCount: 10), ct));
        Assert.Contains("disabled", replayEx.Message, StringComparison.OrdinalIgnoreCase);

        ManagementResourceNotFoundException purgeEx = await Assert.ThrowsExactlyAsync<ManagementResourceNotFoundException>(
            () => service.PurgeDeadLettersAsync(TempNoDlqSlug, new DeadLetterPurgeRequest(Confirm: true, MaxCount: 10), ct));
        Assert.Contains("disabled", purgeEx.Message, StringComparison.OrdinalIgnoreCase);

        Assert.AreEqual(0, dlqStore.PeekCalls);

        // Verify filter maps ManagementResourceNotFoundException -> 404 Not Found.
        var filter = new ManagementApiExceptionFilter();
        var httpContext = new DefaultHttpContext();
        object? result = await filter.InvokeAsync(
            new DefaultEndpointFilterInvocationContext(httpContext),
            _ => ValueTask.FromException<object?>(peekEx));

        Assert.IsInstanceOfType<IStatusCodeHttpResult>(result);
        Assert.AreEqual(StatusCodes.Status404NotFound, ((IStatusCodeHttpResult)result).StatusCode);
    }

    /// <summary>
    /// Verifies <see cref="DeadLetterManagementService"/> permits peek, replay, and purge when targeting
    /// a temporary endpoint with <c>HasDeadLetterQueue == true</c>.
    /// </summary>
    [TestMethod]
    public async Task DeadLetterManagementService_TemporaryEndpointWithDlq_PermitsPeekReplayAndPurge()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildDurableModel(DurableOrders);
        string dlqQueueName = TopologyModel.FormatEndpointDeadLetterQueueName(TempWithDlqSlug);
        string dlqServiceUri = TopologyModel.FormatEndpointDeadLetterServiceUri(ServicePrefix, TempWithDlqSlug);
        var tempWithDlq = new TemporaryEndpointRecord(
            EndpointName: TempWithDlqSlug,
            QueueName: TopologyModel.FormatEndpointQueueName(TempWithDlqSlug),
            ServiceName: TopologyModel.FormatEndpointServiceUri(ServicePrefix, TempWithDlqSlug),
            DeadLetterQueueName: dlqQueueName,
            DeadLetterServiceName: dlqServiceUri,
            OwnerInstanceId: "pod-audit-2",
            OwnerPrincipalId: null,
            ApplicationName: "audit-worker",
            OrphanTtlSeconds: 300,
            State: (byte)TemporaryEndpointState.Active,
            CreatedAtUtc: BaseTime,
            LastHeartbeatUtc: BaseTime,
            ExpiresAtUtc: BaseTime.AddMinutes(5));

        DeadLetterQueueEntry entry1 = CreateDlqEntry(model.DlqMessageTypeUri, TempWithDlqSlug, BaseTime);
        DeadLetterQueueEntry entry2 = CreateDlqEntry(model.DlqMessageTypeUri, TempWithDlqSlug, BaseTime.AddSeconds(5));
        var dlqStore = new StubDeadLetterQueueStore([entry1, entry2]);
        var service = CreateDeadLetterService(model, dlqStore, new StubTemporaryEndpointStore([tempWithDlq]));

        DeadLetterPeekResponse peek = await service.PeekDeadLettersAsync(TempWithDlqSlug, maxCount: 10, cancellationToken: ct);
        Assert.AreEqual(2, peek.Count);
        Assert.AreEqual(TempWithDlqSlug, peek.EndpointName);

        DeadLetterReplayResponse replay = await service.ReplayDeadLettersAsync(
            TempWithDlqSlug,
            new DeadLetterReplayRequest(MaxCount: 1),
            ct);
        Assert.AreEqual(1, replay.ReplayedCount);

        dlqStore.Entries.Clear();
        dlqStore.Entries.Add(CreateDlqEntry(model.DlqMessageTypeUri, TempWithDlqSlug, BaseTime.AddSeconds(10)));

        DeadLetterPurgeResponse purge = await service.PurgeDeadLettersAsync(
            TempWithDlqSlug,
            new DeadLetterPurgeRequest(Confirm: true, MaxCount: 10),
            ct);
        Assert.AreEqual(1, purge.PurgedCount);
    }

    /// <summary>
    /// Verifies <c>monitoring.html</c> includes all Wave 3 ephemeral UI elements, maintains strict CSP
    /// hygiene (single script block, zero inline handlers, zero external resources), contains zero third-party
    /// trademarks, and uses pure LF without BOM or trailing whitespace.
    /// </summary>
    [TestMethod]
    public void MonitoringHtml_ContainsEphemeralSeparationStrictCspAndZeroTrademarks()
    {
        byte[] bytes = LoadEmbeddedHtmlBytes();
        bool hasUtf8Bom = bytes.Length >= 3 && bytes[0] == 0xEF && bytes[1] == 0xBB && bytes[2] == 0xBF;
        Assert.IsFalse(hasUtf8Bom, "monitoring.html must be UTF-8 without BOM.");

        string html = Encoding.UTF8.GetString(bytes);
        Assert.DoesNotContain("\r", html, StringComparison.Ordinal);
        Assert.IsTrue(html.EndsWith('\n'), "monitoring.html must end with a single trailing LF.");

        string[] lines = html.Split('\n');
        for (int i = 0; i < lines.Length; i++)
        {
            Assert.IsFalse(
                lines[i].EndsWith(' ') || lines[i].EndsWith('\t'),
                $"Line {i + 1} in monitoring.html must not contain trailing whitespace.");
        }

        // Exactly one <script> block.
        int openIndex = html.IndexOf(ScriptOpenTag, StringComparison.Ordinal);
        Assert.IsGreaterThanOrEqualTo(0, openIndex);
        int contentStart = openIndex + ScriptOpenTag.Length;
        Assert.AreEqual(-1, html.IndexOf(ScriptOpenTag, contentStart, StringComparison.Ordinal));
        int closeIndex = html.IndexOf(ScriptCloseTag, contentStart, StringComparison.Ordinal);
        Assert.IsGreaterThan(contentStart, closeIndex);
        Assert.AreEqual(-1, html.IndexOf(ScriptCloseTag, closeIndex + ScriptCloseTag.Length, StringComparison.Ordinal));

        // Zero inline event handlers and zero external CDN references.
        Assert.IsFalse(InlineEventHandlerRegex().IsMatch(html), "monitoring.html must contain zero inline event attributes.");
        Assert.DoesNotContain("<script src=", html, StringComparison.OrdinalIgnoreCase);
        Assert.IsFalse(ExternalResourceRegex().IsMatch(html), "monitoring.html must not reference external HTTP/HTTPS assets.");

        // Required Wave 3 ephemeral UI markers.
        string[] requiredMarkers =
        [
            "id=\"kpiEphemeral\"",
            "id=\"ephemeralEndpointsCard\"",
            "id=\"ephemeralEndpointsBody\"",
            ".badge-ephemeral",
            "badge badge-ephemeral",
            "Ephemeral Fan-Out Endpoints",
            "allEndpoints.filter(e => !e.isTemporary)",
            "allEndpoints.filter(e => e.isTemporary)",
            "allEndpoints.filter(e => !e.isTemporary || e.hasDeadLetterQueue)",
            "formatRemainingTtl",
            "No DLQ",
            "[Ephemeral]",
            "#a855f7",
            "stroke-dasharray=\"6 3\"",
            "Disabled",
            "Inspect DLQ",
            "data-action=\"inspect-dlq\"",
            "addEventListener",
        ];

        foreach (string marker in requiredMarkers)
        {
            Assert.Contains(marker, html, StringComparison.Ordinal);
        }

        // Zero third-party broker or framework trademarks.
        Assert.IsFalse(
            ThirdPartyTrademarkRegex().IsMatch(html),
            "monitoring.html must not contain third-party broker or framework trademarks.");
    }

    private static TopologyModel BuildDurableModel(params string[] endpoints)
    {
        var topologyOptions = new TopologyOptions
        {
            SchemaName = SchemaName,
            ServicePrefix = ServicePrefix,
        };
        foreach (string ep in endpoints)
        {
            topologyOptions.Endpoints.Add(new EndpointTopologyDefinition(ep));
        }

        return TopologyModel.Build(topologyOptions);
    }

    private static DeadLetterManagementService CreateDeadLetterService(
        TopologyModel model,
        StubDeadLetterQueueStore dlqStore,
        ITemporaryEndpointStore tempStore)
    {
        var transport = new StubTransport(dlqStore);
        var dialogPool = new StubDialogPool();
        return new DeadLetterManagementService(
            new StubTopologyStateProvider(model),
            new StubDispatcher(),
            new StubTransactionFactory(),
            dlqStore,
            transport,
            new ServiceBrokerSystemMessageHandler(transport),
            new DeadLetterRouter(dialogPool, logger: null, timeProvider: new FixedTimeProvider(BaseTime)),
            new SystemTextJsonMessageSerializer(),
            Options.Create(new ManagementOptions { ReadOnlyMode = false }),
            new FixedTimeProvider(BaseTime),
            tempStore);
    }

    private static DeadLetterQueueEntry CreateDlqEntry(string dlqMessageTypeUri, string endpointName, DateTimeOffset when)
    {
        var original = new MessageEnvelope
        {
            MessageId = Guid.NewGuid(),
            MessageType = "urn:message:audit:event:v1",
            MessageTypes = ["urn:message:audit:event:v1"],
            SentAt = when.AddSeconds(-30),
            SourceService = endpointName,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            ContentType = SystemTextJsonMessageSerializer.DefaultContentType,
            Payload = JsonSerializer.SerializeToElement(new { id = 1 }),
        };

        var envelope = new DeadLetterEnvelope(
            DeadLetterEnvelope.CurrentVersion,
            when,
            DeadLetterReason.RetryExhausted,
            endpointName,
            TopologyModel.FormatEndpointServiceUri(ServicePrefix, endpointName),
            Guid.NewGuid(),
            1,
            new FaultMetadata("System.InvalidOperationException", "boom", null, 3, 0, "host-1"),
            original,
            Convert.ToBase64String(Encoding.UTF8.GetBytes("{\"id\":1}")));

        return new DeadLetterQueueEntry(
            Guid.NewGuid(),
            1,
            dlqMessageTypeUri,
            JsonSerializer.SerializeToUtf8Bytes(envelope, DlqJsonOptions));
    }

    private static byte[] LoadEmbeddedHtmlBytes()
    {
        using Stream stream = typeof(MonitoringWebUiEndpoints).Assembly.GetManifestResourceStream(WebUiResourceName)
            ?? throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' was not found.");
        using var memory = new MemoryStream();
        stream.CopyTo(memory);
        return memory.ToArray();
    }

    [GeneratedRegex(@"\bon[a-z]+\s*=", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex InlineEventHandlerRegex();

    [GeneratedRegex(@"(?:<(?:script|link)\b[^>]*\b(?:src|href)\s*=\s*[""']https?://|@import\s+(?:url\()?[""']?https?://)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ExternalResourceRegex();

    [GeneratedRegex(@"\b(?:masstransit|rabbitmq|kafka|nservicebus|rebus|activemq|pulsar|nats)\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ThirdPartyTrademarkRegex();

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class StubTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "svc-wave3-test";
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

    private sealed class StubCatalogStore(BrokerDiagnosticsCatalogSnapshot snapshot) : IBrokerCatalogStore
    {
        public string TargetDescription => "sql-test/db-test";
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

    private sealed class StubTemporaryEndpointStore(List<TemporaryEndpointRecord> records) : ITemporaryEndpointStore
    {
        public Task<TemporaryEndpointRegistrationResult> RegisterOrRenewAsync(string schemaName, TemporaryEndpointRecord record, int maxTemporaryEndpoints, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<bool> TryRenewLeaseAsync(string schemaName, string endpointName, string ownerInstanceId, string? ownerPrincipalId, DateTimeOffset lastHeartbeatUtc, DateTimeOffset expiresAtUtc, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<bool> MarkDrainingAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<bool> DeleteAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<TemporaryEndpointRecord?> GetByNameAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(records.FirstOrDefault(r => string.Equals(r.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase)));
        public Task<IReadOnlyList<TemporaryEndpointRecord>> ListAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TemporaryEndpointRecord>>(records);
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

    private sealed class StubDeadLetterQueueStore(List<DeadLetterQueueEntry> entries) : IDeadLetterQueueStore
    {
        public List<DeadLetterQueueEntry> Entries { get; } = entries;
        public int PeekCalls { get; private set; }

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
            List<DeadLetterQueueEntry> matched = [];
            int scanned = 0;
            foreach (DeadLetterQueueEntry entry in Entries)
            {
                if (scanned >= maxScanCount)
                {
                    break;
                }

                scanned++;
                if (predicate is null || predicate(entry))
                {
                    matched.Add(entry);
                    if (matched.Count >= maxMatches)
                    {
                        break;
                    }
                }
            }

            return Task.FromResult(new DeadLetterPeekBatch(matched, scanned, HasMore: false));
        }

        public Task<bool> ServiceExistsAsync(IBrokerTransactionContext transaction, string serviceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }

    private sealed class StubTransport(StubDeadLetterQueueStore dlqStore) : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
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
            if (dlqStore.Entries.Count == 0)
            {
                return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
            }

            int take = Math.Min(batchSize, dlqStore.Entries.Count);
            List<DeadLetterQueueEntry> taken = dlqStore.Entries.Take(take).ToList();
            dlqStore.Entries.RemoveRange(0, take);
            ReceivedBrokerMessage[] batch =
            [
                .. taken.Select(static e => new ReceivedBrokerMessage(
                    Guid.NewGuid(),
                    e.ConversationHandle,
                    e.MessageSequenceNumber,
                    e.MessageTypeName,
                    e.MessageBody,
                    "//servicebroker.net/services/dlq",
                    "//servicebroker.net/v1/contracts/dlq",
                    1)),
            ];
            return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>(batch);
        }

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class StubDialogPool : IDialogPool
    {
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;
        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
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

    private sealed class StubTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubTransactionContext());
        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubTransactionContext());
        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            await using IBrokerTransactionContext tx = new StubTransactionContext();
            await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            await using IBrokerTransactionContext tx = new StubTransactionContext();
            TResult result = await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return result;
        }
    }

    private sealed class StubTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
