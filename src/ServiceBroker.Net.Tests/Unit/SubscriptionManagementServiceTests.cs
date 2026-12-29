using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests covering Wave 4 management services: binding-aware subscription listing and deletion,
/// <see cref="PipelineDiagnosticsService"/> alternate endpoint reporting, and manual recurring schedule
/// <c>RoutingKey</c> validation/persistence/listing.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SubscriptionManagementServiceTests
{
    private const string Schema = "sb";
    private const string OrdersUrn = "urn:message:orders:created:v1";
    private const string EuService = "//servicebroker.net/services/orders-eu";
    private static readonly DateTimeOffset FixedNow = new(2026, 12, 27, 12, 0, 0, TimeSpan.Zero);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ListSubscriptionsAsync_ReturnsBindingKeyPatternHeaderFiltersAndMatchMode()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var filters = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["x-region"] = "eu",
            ["x-tier"] = "vip",
        };
        string filteredKey = SubscriptionBindingKey.Compute("orders.eu.*", filters, HeaderMatchMode.Any);

        var registry = new InMemorySubscriptionRegistry(
        [
            new SubscriptionDto(
                OrdersUrn,
                EuService,
                "orders-eu",
                FixedNow,
                FixedNow,
                BindingKey: SubscriptionBindingKey.Unfiltered,
                RoutingKeyPattern: null,
                HeaderFilters: null,
                MatchAllHeaders: true),
            new SubscriptionDto(
                OrdersUrn,
                EuService,
                "orders-eu",
                FixedNow,
                FixedNow,
                BindingKey: filteredKey,
                RoutingKeyPattern: "orders.eu.*",
                HeaderFilters: filters,
                MatchAllHeaders: false),
        ]);

        var service = new SubscriptionManagementService(new StubTopologyProvider(), registry);
        IReadOnlyList<SubscriptionDto> items = await service.ListSubscriptionsAsync(ct);

        Assert.HasCount(2, items);
        SubscriptionDto unfiltered = items.Single(static s => s.BindingKey == SubscriptionBindingKey.Unfiltered);
        Assert.IsNull(unfiltered.RoutingKeyPattern);
        Assert.IsNull(unfiltered.HeaderFilters);
        Assert.IsTrue(unfiltered.MatchAllHeaders);

        SubscriptionDto filtered = items.Single(s => s.BindingKey == filteredKey);
        Assert.AreEqual("orders.eu.*", filtered.RoutingKeyPattern);
        Assert.IsNotNull(filtered.HeaderFilters);
        Assert.AreEqual("eu", filtered.HeaderFilters["x-region"]);
        Assert.AreEqual("vip", filtered.HeaderFilters["x-tier"]);
        Assert.IsFalse(filtered.MatchAllHeaders);
    }

    [TestMethod]
    public async Task DeleteSubscriptionAsync_ExplicitBindingKeyDeletesOnlyThatBinding_EmptyStringTargetsUnfiltered_NullDeletesAll()
    {
        CancellationToken ct = TestContext.CancellationToken;
        string key1 = SubscriptionBindingKey.Compute("orders.eu.*", null, HeaderMatchMode.All);
        string key2 = SubscriptionBindingKey.Compute("orders.#", null, HeaderMatchMode.All);
        var registry = new InMemorySubscriptionRegistry(
        [
            new SubscriptionDto(OrdersUrn, EuService, "orders-eu", FixedNow, FixedNow, SubscriptionBindingKey.Unfiltered),
            new SubscriptionDto(OrdersUrn, EuService, "orders-eu", FixedNow, FixedNow, key1, "orders.eu.*"),
            new SubscriptionDto(OrdersUrn, EuService, "orders-eu", FixedNow, FixedNow, key2, "orders.#"),
        ]);

        var service = new SubscriptionManagementService(new StubTopologyProvider(), registry);

        // 1. Explicit BindingKey removes only key1.
        Assert.IsTrue(await service.DeleteSubscriptionAsync(new DeleteSubscriptionRequest(OrdersUrn, EuService, key1), ct));
        Assert.AreEqual(key1, registry.LastDeletedBindingKey);
        IReadOnlyList<SubscriptionDto> afterFirst = await service.ListSubscriptionsAsync(ct);
        Assert.HasCount(2, afterFirst);
        Assert.IsTrue(afterFirst.Any(static s => s.BindingKey == SubscriptionBindingKey.Unfiltered));
        Assert.IsTrue(afterFirst.Any(s => s.BindingKey == key2));

        // 2. Empty string targets strictly the unfiltered binding.
        Assert.IsTrue(await service.DeleteSubscriptionAsync(new DeleteSubscriptionRequest(OrdersUrn, EuService, string.Empty), ct));
        Assert.AreEqual(string.Empty, registry.LastDeletedBindingKey);
        IReadOnlyList<SubscriptionDto> afterSecond = await service.ListSubscriptionsAsync(ct);
        Assert.HasCount(1, afterSecond);
        Assert.AreEqual(key2, afterSecond[0].BindingKey);

        // 3. Deleting the same unfiltered binding again returns false.
        Assert.IsFalse(await service.DeleteSubscriptionAsync(new DeleteSubscriptionRequest(OrdersUrn, EuService, string.Empty), ct));

        // 4. Null BindingKey removes all remaining bindings for (MessageType, SubscriberService).
        registry.Add(new SubscriptionDto(OrdersUrn, EuService, "orders-eu", FixedNow, FixedNow, key1, "orders.eu.*"));
        Assert.IsTrue(await service.DeleteSubscriptionAsync(new DeleteSubscriptionRequest(OrdersUrn, EuService, BindingKey: null), ct));
        Assert.IsNull(registry.LastDeletedBindingKey);
        Assert.IsEmpty(await service.ListSubscriptionsAsync(ct));
    }

    [TestMethod]
    public async Task DeleteSubscriptionAsync_OversizedBindingKey_ThrowsValidationException()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var service = new SubscriptionManagementService(new StubTopologyProvider(), new InMemorySubscriptionRegistry([]));
        string oversizedKey = new('a', SubscriptionBindingKey.MaxLength + 1);

        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(() =>
            service.DeleteSubscriptionAsync(new DeleteSubscriptionRequest(OrdersUrn, EuService, oversizedKey), ct));
    }

    [TestMethod]
    public async Task PipelineDiagnosticsService_GetOverview_ExposesConfiguredAlternateEndpointOrNull()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var snapshot = new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStats: new Dictionary<string, (bool, long)>(StringComparer.OrdinalIgnoreCase),
            QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            ConversationStates: [],
            TransmissionErrors: []);

        var configuredService = new PipelineDiagnosticsService(
            new StubTopologyProvider(),
            new StubCatalogStore(snapshot),
            new StubScheduledStore(),
            new InMemorySubscriptionRegistry([]),
            new StubReceiveDiagnostics(),
            transportOptions: Options.Create(new SqlServerTransportOptions
            {
                ConnectionString = "Server=localhost;Database=sb_ut;Integrated Security=true;TrustServerCertificate=true;",
                AlternateEndpoint = "unroutable",
            }));

        PipelineOverviewDto withAlternate = await configuredService.GetOverviewAsync(ct);
        Assert.AreEqual("unroutable", withAlternate.AlternateEndpoint);

        var blankService = new PipelineDiagnosticsService(
            new StubTopologyProvider(),
            new StubCatalogStore(snapshot),
            new StubScheduledStore(),
            new InMemorySubscriptionRegistry([]),
            new StubReceiveDiagnostics(),
            transportOptions: Options.Create(new SqlServerTransportOptions
            {
                ConnectionString = "Server=localhost;Database=sb_ut;Integrated Security=true;TrustServerCertificate=true;",
                AlternateEndpoint = "   ",
            }));

        PipelineOverviewDto withoutAlternate = await blankService.GetOverviewAsync(ct);
        Assert.IsNull(withoutAlternate.AlternateEndpoint);
    }

    [TestMethod]
    public async Task RecurringScheduleManagementService_CreateUpdateList_ValidatesAndPreservesRoutingKey()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var serializer = new SystemTextJsonMessageSerializer();
        var store = new InMemoryRecurringScheduleStore();
        var recurringService = new RecurringScheduleService(
            new StubTopologyProvider(),
            new StubDispatcher(),
            store,
            new FakeBrokerTransactionFactory(),
            new FakeBrokerTransport(),
            serializer,
            Options.Create(new SqlServerTransportOptions
            {
                ConnectionString = "Server=localhost;Database=sb_ut;Integrated Security=true;TrustServerCertificate=true;",
            }));

        var management = new RecurringScheduleManagementService(
            new StubTopologyProvider(),
            store,
            recurringService,
            serializer,
            Options.Create(new ManagementOptions { EnablePayloadInspection = true }));

        using JsonDocument payload = JsonDocument.Parse("""{"job":"sync"}""");

        // Invalid routing key on create is rejected with validation exception.
        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(() =>
            management.CreateManualRecurringScheduleAsync(
                new CreateManualRecurringScheduleRequest(
                    ScheduleKey: "ops.invalid-rk",
                    CronExpression: "0 */5 * * *",
                    TimeZoneId: "UTC",
                    MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
                    OperationKind: ScheduledMessageOperationKind.Publish,
                    TargetEndpoint: null,
                    MessageType: OrdersUrn,
                    MessageTypes: [OrdersUrn],
                    PartitionKey: null,
                    TimeToLiveMs: null,
                    Headers: null,
                    Payload: payload.RootElement.Clone(),
                    RoutingKey: "orders.*.bad"),
                payloadInspectionAuthorized: true,
                ct));

        // Valid routing key on create stamps envelope.RoutingKey + sb-routing-key header.
        RecurringScheduleDto created = await management.CreateManualRecurringScheduleAsync(
            new CreateManualRecurringScheduleRequest(
                ScheduleKey: "ops.routed-job",
                CronExpression: "0 */5 * * *",
                TimeZoneId: "UTC",
                MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
                OperationKind: ScheduledMessageOperationKind.Publish,
                TargetEndpoint: null,
                MessageType: OrdersUrn,
                MessageTypes: [OrdersUrn],
                PartitionKey: null,
                TimeToLiveMs: null,
                Headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["x-source"] = "ops" },
                Payload: payload.RootElement.Clone(),
                RoutingKey: "orders.eu.created"),
            payloadInspectionAuthorized: true,
            ct);

        Assert.AreEqual("orders.eu.created", created.RoutingKey);
        MessageEnvelope storedCreateEnvelope = serializer.DeserializeEnvelope(store.Records["ops.routed-job"].EnvelopeJsonUtf8);
        Assert.AreEqual("orders.eu.created", storedCreateEnvelope.RoutingKey);
        Assert.AreEqual("orders.eu.created", storedCreateEnvelope.Headers[ServiceBrokerHeaders.RoutingKey]);

        // Invalid routing key on update is rejected.
        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(() =>
            management.UpdateManualRecurringScheduleAsync(
                "ops.routed-job",
                new UpdateManualRecurringScheduleRequest(
                    CronExpression: "0 */10 * * *",
                    TimeZoneId: "UTC",
                    MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
                    OperationKind: ScheduledMessageOperationKind.Publish,
                    TargetEndpoint: null,
                    MessageType: OrdersUrn,
                    MessageTypes: [OrdersUrn],
                    PartitionKey: null,
                    TimeToLiveMs: null,
                    Headers: null,
                    Payload: null,
                    RoutingKey: "orders..bad"),
                payloadInspectionAuthorized: true,
                ct));

        // Valid routing key on update updates both envelope.RoutingKey and sb-routing-key header.
        RecurringScheduleDto? updated = await management.UpdateManualRecurringScheduleAsync(
            "ops.routed-job",
            new UpdateManualRecurringScheduleRequest(
                CronExpression: "0 */10 * * *",
                TimeZoneId: "UTC",
                MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
                OperationKind: ScheduledMessageOperationKind.Publish,
                TargetEndpoint: null,
                MessageType: OrdersUrn,
                MessageTypes: [OrdersUrn],
                PartitionKey: null,
                TimeToLiveMs: null,
                Headers: null,
                Payload: null,
                RoutingKey: "orders.us.updated"),
            payloadInspectionAuthorized: true,
            ct);

        Assert.IsNotNull(updated);
        Assert.AreEqual("orders.us.updated", updated.RoutingKey);
        MessageEnvelope storedUpdateEnvelope = serializer.DeserializeEnvelope(store.Records["ops.routed-job"].EnvelopeJsonUtf8);
        Assert.AreEqual("orders.us.updated", storedUpdateEnvelope.RoutingKey);
        Assert.AreEqual("orders.us.updated", storedUpdateEnvelope.Headers[ServiceBrokerHeaders.RoutingKey]);

        // List returns RoutingKey.
        RecurringSchedulesResponse listed = await management.ListRecurringSchedulesAsync(10, payloadInspectionAuthorized: true, ct);
        Assert.AreEqual("orders.us.updated", listed.Schedules.Single().RoutingKey);

        // Passing null (omitted) RoutingKey on update preserves both envelope.RoutingKey and sb-routing-key header.
        RecurringScheduleDto? preserved = await management.UpdateManualRecurringScheduleAsync(
            "ops.routed-job",
            new UpdateManualRecurringScheduleRequest(
                CronExpression: "0 */10 * * *",
                TimeZoneId: "UTC",
                MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
                OperationKind: ScheduledMessageOperationKind.Publish,
                TargetEndpoint: null,
                MessageType: OrdersUrn,
                MessageTypes: [OrdersUrn],
                PartitionKey: null,
                TimeToLiveMs: null,
                Headers: null,
                Payload: null,
                RoutingKey: null),
            payloadInspectionAuthorized: true,
            ct);

        Assert.IsNotNull(preserved);
        Assert.AreEqual("orders.us.updated", preserved.RoutingKey);
        MessageEnvelope storedPreservedEnvelope = serializer.DeserializeEnvelope(store.Records["ops.routed-job"].EnvelopeJsonUtf8);
        Assert.AreEqual("orders.us.updated", storedPreservedEnvelope.RoutingKey);
        Assert.AreEqual("orders.us.updated", storedPreservedEnvelope.Headers[ServiceBrokerHeaders.RoutingKey]);

        // Passing empty string RoutingKey explicitly clears both envelope.RoutingKey and sb-routing-key header.
        RecurringScheduleDto? cleared = await management.UpdateManualRecurringScheduleAsync(
            "ops.routed-job",
            new UpdateManualRecurringScheduleRequest(
                CronExpression: "0 */10 * * *",
                TimeZoneId: "UTC",
                MisfirePolicy: RecurringMisfirePolicy.SkipMissed,
                OperationKind: ScheduledMessageOperationKind.Publish,
                TargetEndpoint: null,
                MessageType: OrdersUrn,
                MessageTypes: [OrdersUrn],
                PartitionKey: null,
                TimeToLiveMs: null,
                Headers: null,
                Payload: null,
                RoutingKey: string.Empty),
            payloadInspectionAuthorized: true,
            ct);

        Assert.IsNotNull(cleared);
        Assert.IsNull(cleared.RoutingKey);
        MessageEnvelope storedClearedEnvelope = serializer.DeserializeEnvelope(store.Records["ops.routed-job"].EnvelopeJsonUtf8);
        Assert.IsNull(storedClearedEnvelope.RoutingKey);
        Assert.IsFalse(storedClearedEnvelope.Headers.ContainsKey(ServiceBrokerHeaders.RoutingKey));
    }

    private sealed class InMemorySubscriptionRegistry(IEnumerable<SubscriptionDto> seed) : ISubscriptionRegistry
    {
        private readonly List<SubscriptionDto> _rows = [.. seed];

        public string? LastDeletedBindingKey { get; private set; } = "<unset>";

        public void Add(SubscriptionDto dto) => _rows.Add(dto);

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
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([.. _rows]);

        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default)
        {
            LastDeletedBindingKey = bindingKey;
            int removed = _rows.RemoveAll(r =>
                string.Equals(r.MessageType, messageType, StringComparison.Ordinal)
                && string.Equals(r.SubscriberService, subscriberService, StringComparison.Ordinal)
                && (bindingKey is null || string.Equals(r.BindingKey, bindingKey, StringComparison.Ordinal)));
            return Task.FromResult(removed > 0);
        }

        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) =>
            Task.FromResult(_rows.RemoveAll(r => string.Equals(r.SubscriberService, subscriberService, StringComparison.Ordinal)));
    }

    private sealed class StubTopologyProvider : ITopologyStateProvider
    {
        private readonly TopologyModel _model = TopologyModel.Build(new TopologyOptions
        {
            SchemaName = Schema,
        });

        public string ServiceInstanceId => "unit-test-broker";
        public ITopologyModel CurrentModel => _model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) => TopologyModel.FormatEndpointServiceUri(_model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName)
        {
            endpointName = null;
            return false;
        }
    }

    private sealed class StubCatalogStore(BrokerDiagnosticsCatalogSnapshot snapshot) : IBrokerCatalogStore
    {
        public string TargetDescription => "localhost/sb_ut";
        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(string schemaName, int maxTransmissionQueueErrors, CancellationToken cancellationToken = default) =>
            Task.FromResult(snapshot);
        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(string schemaName, bool checkTransmissionQueue, bool checkDeadLetterDepth, CancellationToken cancellationToken = default) =>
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

    private sealed class FakeBrokerTransactionFactory : IBrokerTransactionFactory
    {
        private sealed class FakeTx : IBrokerTransactionContext
        {
            public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task SafeRollbackAsync() => Task.CompletedTask;
            public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeTx());

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeTx());

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            action(new FakeTx(), cancellationToken);

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            action(new FakeTx(), cancellationToken);
    }

    private sealed class FakeBrokerTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string initiatorServiceUri, string targetServiceUri, string contractUri, bool encryption = false, int? lifetimeSeconds = null, string? targetBrokerInstance = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize = 1, int waitTimeoutMs = 5_000, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class InMemoryRecurringScheduleStore : IRecurringScheduleStore
    {
        public ConcurrentDictionary<string, RecurringScheduleRecord> Records { get; } = new(StringComparer.Ordinal);

        public Task<RecurringScheduleLockedRow?> GetForUpsertLockedAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(ToLocked(Records.TryGetValue(scheduleKey, out RecurringScheduleRecord? r) ? r : null));

        public Task<RecurringScheduleLockedRow?> TryLockByKeyAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(ToLocked(Records.TryGetValue(scheduleKey, out RecurringScheduleRecord? r) ? r : null));

        public Task<RecurringScheduleLockedRow?> TryLockByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.FromResult(ToLocked(Records.Values.FirstOrDefault(r => r.ConversationHandle == conversationHandle)));

        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default)
        {
            Records[model.ScheduleKey] = new RecurringScheduleRecord(
                model.ScheduleKey,
                model.ConversationHandle,
                model.Origin,
                model.CronExpression,
                model.TimeZoneId,
                model.MisfirePolicy,
                model.OperationKind,
                model.TargetEndpoint,
                model.PartitionKey,
                model.MessageTypes ?? [],
                model.EnvelopeJsonUtf8,
                model.TimeToLiveMs,
                model.IsPaused,
                model.NextFireTimeUtc.HasValue ? new DateTimeOffset(DateTime.SpecifyKind(model.NextFireTimeUtc.Value, DateTimeKind.Utc)) : null,
                LastFireTimeUtc: null,
                TotalFireCount: 0,
                new DateTimeOffset(DateTime.SpecifyKind(model.TimestampUtc, DateTimeKind.Utc)),
                new DateTimeOffset(DateTime.SpecifyKind(model.TimestampUtc, DateTimeKind.Utc)));
            return Task.CompletedTask;
        }

        public Task UpdateDefinitionAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default)
        {
            RecurringScheduleRecord existing = Records[model.ScheduleKey];
            Records[model.ScheduleKey] = existing with
            {
                ConversationHandle = model.ConversationHandle,
                CronExpression = model.CronExpression,
                TimeZoneId = model.TimeZoneId,
                MisfirePolicy = model.MisfirePolicy,
                OperationKind = model.OperationKind,
                TargetEndpoint = model.TargetEndpoint,
                PartitionKey = model.PartitionKey,
                MessageTypes = model.MessageTypes ?? [],
                EnvelopeJsonUtf8 = model.EnvelopeJsonUtf8,
                TimeToLiveMs = model.TimeToLiveMs,
                IsPaused = model.IsPaused,
                NextFireTimeUtc = model.NextFireTimeUtc.HasValue ? new DateTimeOffset(DateTime.SpecifyKind(model.NextFireTimeUtc.Value, DateTimeKind.Utc)) : null,
                UpdatedAtUtc = new DateTimeOffset(DateTime.SpecifyKind(model.TimestampUtc, DateTimeKind.Utc)),
            };
            return Task.CompletedTask;
        }

        public Task RecordFireAndRearmAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime? lastFireTimeUtc, bool incrementFireCount, DateTime updatedAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SetPausedStateAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, bool isPaused, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime updatedAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<(bool Deleted, Guid? OldConversationHandle)> DeleteAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(Records.TryRemove(scheduleKey, out RecurringScheduleRecord? r) ? (true, r.ConversationHandle) : (false, (Guid?)null));

        public Task<IReadOnlyList<string>> ListActiveKeysWithNullHandleAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public Task<IReadOnlyList<RecurringScheduleRecord>> ListAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<RecurringScheduleRecord>>([.. Records.Values.Take(maxCount)]);

        public Task<RecurringScheduleCounts> GetCountsAsync(string schemaName, CancellationToken cancellationToken = default)
        {
            long paused = Records.Values.LongCount(static r => r.IsPaused);
            return Task.FromResult(new RecurringScheduleCounts(Records.Count, Records.Count - paused, paused));
        }

        private static RecurringScheduleLockedRow? ToLocked(RecurringScheduleRecord? r) =>
            r is null
                ? null
                : new RecurringScheduleLockedRow(
                    r.ScheduleKey,
                    r.ConversationHandle,
                    r.Origin,
                    r.CronExpression,
                    r.TimeZoneId,
                    r.MisfirePolicy,
                    r.OperationKind,
                    r.TargetEndpoint,
                    r.PartitionKey,
                    r.MessageTypes,
                    r.EnvelopeJsonUtf8,
                    r.TimeToLiveMs,
                    r.IsPaused,
                    r.NextFireTimeUtc,
                    r.LastFireTimeUtc,
                    r.TotalFireCount,
                    r.CreatedAtUtc);
    }
}
