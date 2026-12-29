using System.Reflection;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Phase 11 unit tests covering:
/// <c>UT-10</c> (assembly reference boundary isolation per <c>ADR-011</c> &amp; <c>NFR-022</c>, plus TestBench destructive-action safety guards)
/// and <c>UT-11</c> (Management API guardrails: <c>ReadOnlyMode</c>, gated <c>AllowAdministrativeDialogCleanup</c>, and default payload redaction per <c>ADR-012</c> &amp; <c>NFR-011</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase11ManagementAndTestBenchUnitTests
{
    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    private static readonly JsonSerializerOptions WebJsonOptions = new(JsonSerializerDefaults.Web);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void ProjectDependencyBoundariesEnforceZeroSqlClientInClientAndZeroTestBenchInProduction()
    {
        // UT-10: ADR-011, NFR-009, NFR-022
        Assembly abstractionsAsm = typeof(IBus).Assembly;
        Assembly clientAsm = typeof(ServiceBrokerClientOptions).Assembly;
        Assembly serviceAsm = typeof(ServiceBrokerServiceExtensions).Assembly;

        static string[] GetReferencedNames(Assembly asm) =>
            asm.GetReferencedAssemblies().Select(static a => a.Name ?? string.Empty).ToArray();

        string[] absRefs = GetReferencedNames(abstractionsAsm);
        string[] clientRefs = GetReferencedNames(clientAsm);
        string[] serviceRefs = GetReferencedNames(serviceAsm);

        Assert.IsFalse(
            absRefs.Any(static n => n.Contains("SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions must have ZERO reference to Microsoft.Data.SqlClient (ADR-011).");
        Assert.IsFalse(
            clientRefs.Any(static n => n.Contains("SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client must have ZERO reference to Microsoft.Data.SqlClient (ADR-011).");

        Assert.IsFalse(
            absRefs.Any(static n => n.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions must NEVER reference ServiceBroker.Net.TestBench (NFR-022).");
        Assert.IsFalse(
            clientRefs.Any(static n => n.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client must NEVER reference ServiceBroker.Net.TestBench (NFR-022).");
        Assert.IsFalse(
            serviceRefs.Any(static n => n.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Service must NEVER reference ServiceBroker.Net.TestBench (NFR-022).");
    }

    [TestMethod]
    public void TestBenchSafetyGuardRejectsNonTestDatabasesAndAllowsConfiguredPrefixOrExplicitOverride()
    {
        // UT-10: NFR-022
        var defaultOpts = new TestBenchOptions { AllowedTestDatabasePrefix = "sb_test_", AllowDestructiveOperations = false };

        Assert.ThrowsExactly<TestBenchSafetyException>(() =>
            TestBenchSafetyGuard.EnsureDestructiveAllowed(
                "new-broker",
                "Server=prod-sql;Database=OrdersProduction;User Id=sa;Password=x;",
                defaultOpts));

        Assert.ThrowsExactly<TestBenchSafetyException>(() =>
            TestBenchSafetyGuard.EnsureDestructiveAllowed(
                "kill-worker-spids",
                "Server=prod-sql;Database=master;User Id=sa;Password=x;",
                defaultOpts));

        Assert.ThrowsExactly<TestBenchSafetyException>(() =>
            TestBenchSafetyGuard.EnsureDestructiveAllowed(
                "disable-queue",
                "Server=prod-sql;User Id=sa;Password=x;", // missing Database
                defaultOpts));

        // Allowed when matching prefix
        string allowedDb = TestBenchSafetyGuard.EnsureDestructiveAllowed(
            "disable-queue",
            "Server=localhost;Database=sb_test_e2e_01;User Id=sa;Password=x;",
            defaultOpts);
        Assert.AreEqual("sb_test_e2e_01", allowedDb);

        // Allowed when AllowDestructiveOperations override is explicitly set
        var overrideOpts = new TestBenchOptions { AllowDestructiveOperations = true };
        string overriddenDb = TestBenchSafetyGuard.EnsureDestructiveAllowed(
            "reset-test-db",
            "Server=localhost;Database=custom_dev_db;User Id=sa;Password=x;",
            overrideOpts);
        Assert.AreEqual("custom_dev_db", overriddenDb);
    }

    [TestMethod]
    public async Task ManagementReadOnlyModeBlocksAllMutatingOperations()
    {
        // UT-11: FR-049, ADR-012
        using DisposableManagementHarness harness = CreateManagementServices(new ManagementOptions
        {
            ReadOnlyMode = true,
            AllowAdministrativeDialogCleanup = true,
        });

        await Assert.ThrowsExactlyAsync<ManagementOperationForbiddenException>(async () =>
            await harness.DeadLetters.ReplayDeadLettersAsync("orders", new DeadLetterReplayRequest(10), TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ManagementOperationForbiddenException>(async () =>
            await harness.DeadLetters.PurgeDeadLettersAsync("orders", new DeadLetterPurgeRequest(Confirm: true, MaxCount: 10), TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ManagementOperationForbiddenException>(async () =>
            await harness.Subscriptions.DeleteSubscriptionAsync(
                new DeleteSubscriptionRequest("urn:message:orders:evt:v1", "//servicebroker.net/services/orders"),
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ManagementOperationForbiddenException>(async () =>
            await harness.DialogMaintenance.CleanupOrphanedDialogsAsync(
                new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60),
                TestContext.CancellationToken));

        // Read-only script export still succeeds
        TopologyScriptResponse script = harness.Topology.GenerateTopologyScript("sb_service_runtime");
        Assert.Contains("CREATE SCHEMA", script.Script, StringComparison.Ordinal);
        Assert.Contains("[sb_service_runtime]", script.Script, StringComparison.Ordinal);
        Assert.IsNull(script.SqlProducerRole);

        // Dual grant script export returns both grant sections and sets SqlProducerRole
        TopologyScriptResponse dualRoleScript = harness.Topology.GenerateTopologyScript("sb_service_runtime", "sb_sql_producer");
        Assert.AreEqual("sb_service_runtime", dualRoleScript.GrantRole);
        Assert.AreEqual("sb_sql_producer", dualRoleScript.SqlProducerRole);
        Assert.Contains("[sb_service_runtime]", dualRoleScript.Script, StringComparison.Ordinal);
        Assert.Contains("GRANT EXECUTE ON [sb].[sp_Send] TO [sb_sql_producer];", dualRoleScript.Script, StringComparison.Ordinal);
        Assert.Contains("GRANT EXECUTE ON [sb].[sp_Publish] TO [sb_sql_producer];", dualRoleScript.Script, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task ManagementAdminDialogCleanupEnforcesTripleOptInGuardrails()
    {
        // UT-11: FR-049, ADR-003, ADR-012
        // 1. Disabled by default -> 403 Forbidden
        using DisposableManagementHarness defaultHarness = CreateManagementServices(new ManagementOptions());
        DialogMaintenanceService defaultDialogs = defaultHarness.DialogMaintenance;
        Assert.IsFalse(defaultDialogs.Options.AllowAdministrativeDialogCleanup);
        await Assert.ThrowsExactlyAsync<ManagementOperationForbiddenException>(async () =>
            await defaultDialogs.CleanupOrphanedDialogsAsync(
                new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60),
                TestContext.CancellationToken));

        // 2. Enabled in options, but ConfirmForce = false -> 400 Validation error
        using DisposableManagementHarness optedInHarness = CreateManagementServices(new ManagementOptions
        {
            AllowAdministrativeDialogCleanup = true,
        });
        DialogMaintenanceService optedInDialogs = optedInHarness.DialogMaintenance;

        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(async () =>
            await optedInDialogs.CleanupOrphanedDialogsAsync(
                new CleanupDialogsRequest(ConfirmForce: false, OlderThanMinutes: 60),
                TestContext.CancellationToken));

        // 3. Enabled & ConfirmForce = true, but OlderThanMinutes <= 0 -> 400 Validation error
        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(async () =>
            await optedInDialogs.CleanupOrphanedDialogsAsync(
                new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 0),
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(async () =>
            await optedInDialogs.CleanupOrphanedDialogsAsync(
                new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: -5),
                TestContext.CancellationToken));
    }

    [TestMethod]
    public void DeadLetterDtoMapperRedactsPayloadAndRawBytesByDefaultAndExposesOnlyWhenOptedIn()
    {
        // UT-11 + UT-09: NFR-011, ADR-012
        const string secretValue = "CREDIT-CARD-4111-SECRET";
        using JsonDocument payloadDoc = JsonDocument.Parse($$"""{"card":"{{secretValue}}"}""");

        var envelope = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut11:payment:v1",
            MessageTypes = ["urn:message:ut11:payment:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "checkout",
            Payload = payloadDoc.RootElement.Clone(),
        };

        var dlq = new DeadLetterEnvelope(
            DlqVersion: "1.0",
            DeadLetteredAt: DateTimeOffset.UtcNow,
            Reason: DeadLetterReason.RetryExhausted,
            OriginalEndpoint: "payments",
            OriginalService: "//servicebroker.net/services/payments",
            OriginalConversationHandle: Guid.NewGuid(),
            OriginalMessageSequenceNumber: 7,
            Fault: new FaultMetadata("System.InvalidOperationException", "Failed Password=TopSecretSql99", null, 3, 0, "node-1"),
            OriginalEnvelope: envelope,
            RawBodyBase64: Convert.ToBase64String(Encoding.UTF8.GetBytes(secretValue)));

        byte[] dlqBytes = JsonSerializer.SerializeToUtf8Bytes(dlq, DlqJsonOptions);

        // Default: includePayload = false -> Payload & RawBodyBase64 MUST be null, password scrubbed from fault message
        DeadLetterSummaryDto redacted = DeadLetterManagementService.MapDeadLetterToSummaryDto(
            Guid.NewGuid(), 1, dlqBytes, includePayload: false, fallbackEndpoint: "payments");
        Assert.IsTrue(redacted.PayloadRedacted);
        Assert.IsNull(redacted.Payload, "Payload must be redacted by default (NFR-011).");
        Assert.IsNull(redacted.RawBodyBase64, "RawBodyBase64 must be redacted by default (NFR-011).");
        Assert.IsFalse(redacted.FaultMessage.Contains("TopSecretSql99", StringComparison.Ordinal), "Password must be scrubbed from DLQ fault message.");

        // Opt-in: includePayload = true -> Payload & RawBodyBase64 exposed
        DeadLetterSummaryDto inspected = DeadLetterManagementService.MapDeadLetterToSummaryDto(
            Guid.NewGuid(), 1, dlqBytes, includePayload: true, fallbackEndpoint: "payments");
        Assert.IsFalse(inspected.PayloadRedacted);
        Assert.IsNotNull(inspected.Payload);
        Assert.Contains(secretValue, inspected.Payload.Value.GetRawText(), StringComparison.Ordinal);
        Assert.IsNotNull(inspected.RawBodyBase64);

        // Management API DTO serializes DeadLetterReason as string enum name and round-trips cleanly
        string serializedDto = JsonSerializer.Serialize(redacted, WebJsonOptions);
        Assert.Contains("\"reason\":\"RetryExhausted\"", serializedDto, StringComparison.Ordinal);
        DeadLetterSummaryDto? roundTripped = JsonSerializer.Deserialize<DeadLetterSummaryDto>(serializedDto, WebJsonOptions);
        Assert.IsNotNull(roundTripped);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, roundTripped.Reason);
    }

    private static DisposableManagementHarness CreateManagementServices(ManagementOptions managementOptions)
    {
        var factory = new DummySqlFactory();
        var transport = new DummySqlTransport();
        var sqlOpts = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_ut11;User Id=sa;Password=DummyPassword123;",
            SchemaName = "sb",
        });
        var provisioner = new TopologyProvisioner(factory);
        var txFactory = new SqlBrokerTransactionFactory(factory);
        var dialogPoolStore = new SqlDialogPoolStore(txFactory);
        var subscriptionStore = new SqlSubscriptionStore(txFactory);
        var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, sqlOpts);
        var subscriptions = new SubscriptionRegistry(subscriptionStore, sqlOpts);
        var multicast = new MulticastPublishEndpoint(dialogPoolStore, transport, subscriptions, dialogPool, sqlOpts, new SystemTextJsonMessageSerializer());
        var engine = new BrokerEngine(factory, txFactory, provisioner, dialogPool, multicast, sqlOpts);
        var serializer = new SystemTextJsonMessageSerializer();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        var dlqRouter = new DeadLetterRouter(dialogPool);
        IOptions<ManagementOptions> wrappedMgmtOpts = Options.Create(managementOptions);

        var deadLetters = new DeadLetterManagementService(
            engine,
            engine,
            txFactory,
            new SqlDeadLetterQueueStore(txFactory),
            transport,
            systemHandler,
            dlqRouter,
            serializer,
            wrappedMgmtOpts);
        var subscriptionService = new SubscriptionManagementService(engine, subscriptions, wrappedMgmtOpts);
        var dialogMaintenance = new DialogMaintenanceService(
            engine,
            txFactory,
            new SqlDialogMaintenanceStore(),
            dialogPool,
            wrappedMgmtOpts);
        var topology = new TopologyManagementService(engine, factory, provisioner, sqlOpts);

        return new DisposableManagementHarness(
            deadLetters,
            subscriptionService,
            dialogMaintenance,
            topology,
            engine,
            subscriptions,
            dialogPool);
    }

    private sealed class DisposableManagementHarness(
        DeadLetterManagementService deadLetters,
        SubscriptionManagementService subscriptions,
        DialogMaintenanceService dialogMaintenance,
        TopologyManagementService topology,
        params IDisposable[] disposables) : IDisposable
    {
        public DeadLetterManagementService DeadLetters { get; } = deadLetters;
        public SubscriptionManagementService Subscriptions { get; } = subscriptions;
        public DialogMaintenanceService DialogMaintenance { get; } = dialogMaintenance;
        public TopologyManagementService Topology { get; } = topology;

        public void Dispose()
        {
            foreach (IDisposable disposable in disposables)
            {
                disposable.Dispose();
            }
        }
    }

    private sealed class DummySqlFactory : ISqlConnectionFactory
    {
        public ValueTask<Microsoft.Data.SqlClient.SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Not called in unit test.");
        public string DescribeTarget() => "localhost/sb_test_ut11";
    }

    private sealed class DummySqlTransport : IServiceBrokerTransport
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
}
