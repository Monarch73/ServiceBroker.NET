extern alias ServiceAsm;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests verifying Wave 1 &amp; Wave 2 service namespace boundary decoupling, startup pool utilization
/// logging, centralized default constant forwarding, consolidated <see cref="SqlTransientErrorDetector"/>
/// classifiers, pure in-memory management store atomicity, and gRPC error translation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceBoundariesAndSqlDecouplingUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void SqlServerTransportOptionsValidator_EmitsPoolUtilizationWarningOnceAtStartup()
    {
        var captureLogger = new CaptureLogger<SqlServerTransportOptionsValidator>();
        var validator = new SqlServerTransportOptionsValidator(captureLogger);

        var healthyOptions = new SqlServerTransportOptions
        {
            ConnectionString = "Server=sql.internal;Database=OrdersDb;Max Pool Size=100;",
            MaxTotalSqlReceiveWorkers = 64,
        };
        Assert.IsTrue(validator.Validate(null, healthyOptions).Succeeded);
        Assert.AreEqual(0, captureLogger.Entries.Count);

        var highUtilOptions = new SqlServerTransportOptions
        {
            ConnectionString = "Server=sql.internal;Database=OrdersDb;Max Pool Size=100;",
            MaxTotalSqlReceiveWorkers = 70, // 70 + 3 reserved = 73 > 70%
        };

        Assert.IsTrue(validator.Validate(null, highUtilOptions).Succeeded);
        Assert.IsTrue(validator.Validate(null, highUtilOptions).Succeeded);

        List<(LogLevel Level, EventId EventId, string Message)> warnings = captureLogger.Entries
            .Where(static e => e.Level == LogLevel.Warning && e.EventId.Id == ServiceBrokerLogEventIds.PoolUtilizationWarning)
            .ToList();

        Assert.AreEqual(1, warnings.Count);
        Assert.AreEqual(1004, warnings[0].EventId.Id);
        Assert.Contains("OrdersDb", warnings[0].Message, StringComparison.Ordinal);
    }

    [TestMethod]
    public void ServiceDefaultsAndForwardedConstantsRemainConsistent()
    {
        AssertConstantMatches(typeof(TopologyModel), nameof(TopologyModel.DefaultSchemaName), ServiceBrokerServiceDefaults.DefaultSchemaName);
        AssertConstantMatches(typeof(TopologyModel), nameof(TopologyModel.DefaultServicePrefix), ServiceBrokerServiceDefaults.DefaultServicePrefix);
        AssertConstantMatches(typeof(TopologyModel), nameof(TopologyModel.DefaultBrokerServiceName), ServiceBrokerServiceDefaults.DefaultBrokerServiceName);

        AssertConstantMatches(typeof(SqlServiceBrokerTransport), nameof(SqlServiceBrokerTransport.MaxReceiveBatchSize), ServiceBrokerServiceDefaults.MaxReceiveBatchSize);

        AssertConstantMatches(typeof(PoisonMessageGuard), nameof(PoisonMessageGuard.MinRollbackThreshold), ServiceBrokerServiceDefaults.MinPoisonRollbackThreshold);
        AssertConstantMatches(typeof(PoisonMessageGuard), nameof(PoisonMessageGuard.DefaultRollbackThreshold), ServiceBrokerServiceDefaults.DefaultPoisonRollbackThreshold);
        AssertConstantMatches(typeof(PoisonMessageGuard), nameof(PoisonMessageGuard.MaxRollbackThreshold), ServiceBrokerServiceDefaults.MaxPoisonRollbackThreshold);

        var transportOptions = new SqlServerTransportOptions();
        Assert.AreEqual(ServiceBrokerServiceDefaults.DefaultSchemaName, transportOptions.SchemaName);
        Assert.AreEqual(ServiceBrokerServiceDefaults.DefaultServicePrefix, transportOptions.ServicePrefix);
        Assert.AreEqual(ServiceBrokerServiceDefaults.DefaultBrokerServiceName, transportOptions.BrokerServiceName);

        var topologyOptions = new TopologyOptions();
        Assert.AreEqual(ServiceBrokerServiceDefaults.DefaultSchemaName, topologyOptions.SchemaName);
        Assert.AreEqual(ServiceBrokerServiceDefaults.DefaultServicePrefix, topologyOptions.ServicePrefix);
        Assert.AreEqual(ServiceBrokerServiceDefaults.DefaultBrokerServiceName, topologyOptions.BrokerServiceName);
    }

    [TestMethod]
    public void SqlTransientErrorDetector_ClassifiesSqlExceptionPrimarySecondaryAndErrorCodeProvider()
    {
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.IsSqlException(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.TryGetSqlErrorNumber(null!, out _));
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.IsTransient((Exception)null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.IsDeadlock((Exception)null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.IsQueueDisabled(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.IsInvalidObjectName(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.IsPermissionDenied((Exception)null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => SqlTransientErrorDetector.IsDialogStateError((Exception)null!));

        // 1. Real SqlException (primary error)
        SqlException transientPrimary = CreateSqlException(-2);
        SqlException deadlockPrimary = CreateSqlException(SqlErrorNumbers.DeadlockVictim);
        SqlException queueDisabledPrimary = CreateSqlException(SqlErrorNumbers.QueueDisabled);
        SqlException invalidObjectPrimary = CreateSqlException(SqlErrorNumbers.InvalidObjectName);
        SqlException permissionDeniedPrimary = CreateSqlException(SqlErrorNumbers.ObjectPermissionDenied);
        SqlException dialogStatePrimary = CreateSqlException(SqlErrorNumbers.DialogClosed);
        SqlException nonTransientPrimary = CreateSqlException(2627);

        Assert.IsTrue(SqlTransientErrorDetector.IsSqlException(transientPrimary));
        Assert.IsTrue(SqlTransientErrorDetector.TryGetSqlErrorNumber(transientPrimary, out int primaryNum));
        Assert.AreEqual(-2, primaryNum);
        Assert.IsTrue(SqlTransientErrorDetector.IsTransient((Exception)transientPrimary));
        Assert.IsTrue(SqlTransientErrorDetector.IsDeadlock((Exception)deadlockPrimary));
        Assert.IsTrue(SqlTransientErrorDetector.IsQueueDisabled(queueDisabledPrimary));
        Assert.IsTrue(SqlTransientErrorDetector.IsInvalidObjectName(invalidObjectPrimary));
        Assert.IsTrue(SqlTransientErrorDetector.IsPermissionDenied((Exception)permissionDeniedPrimary));
        Assert.IsTrue(SqlTransientErrorDetector.IsDialogStateError((Exception)dialogStatePrimary));
        Assert.IsFalse(SqlTransientErrorDetector.IsTransient((Exception)nonTransientPrimary));

        // 2. Real SqlException (secondary error inside Errors collection when primary is benign 50000)
        SqlException transientSecondary = CreateSqlException(50000, -2);
        SqlException deadlockSecondary = CreateSqlException(50000, SqlErrorNumbers.DeadlockVictim);
        SqlException queueDisabledSecondary = CreateSqlException(50000, SqlErrorNumbers.QueueDisabled);
        SqlException invalidObjectSecondary = CreateSqlException(50000, SqlErrorNumbers.InvalidObjectName);
        SqlException permissionDeniedSecondary = CreateSqlException(50000, SqlErrorNumbers.UserPermissionDenied);
        SqlException dialogStateSecondary = CreateSqlException(50000, SqlErrorNumbers.DialogErrored);

        Assert.IsTrue(SqlTransientErrorDetector.TryGetSqlErrorNumber(deadlockSecondary, out int secondaryPrimaryNum));
        Assert.AreEqual(50000, secondaryPrimaryNum);
        Assert.IsTrue(SqlTransientErrorDetector.IsTransient((Exception)transientSecondary));
        Assert.IsTrue(SqlTransientErrorDetector.IsDeadlock((Exception)deadlockSecondary));
        Assert.IsTrue(SqlTransientErrorDetector.IsQueueDisabled(queueDisabledSecondary));
        Assert.IsTrue(SqlTransientErrorDetector.IsInvalidObjectName(invalidObjectSecondary));
        Assert.IsTrue(SqlTransientErrorDetector.IsPermissionDenied((Exception)permissionDeniedSecondary));
        Assert.IsTrue(SqlTransientErrorDetector.IsDialogStateError((Exception)dialogStateSecondary));

        // 3. ISqlErrorCodeProvider test double (zero SqlException reflection)
        var providerTransient = new FakeSqlErrorCodeException(-2, "timeout");
        var providerDeadlock = new FakeSqlErrorCodeException(SqlErrorNumbers.DeadlockVictim, "deadlock");
        var providerQueueDisabled = new FakeSqlErrorCodeException(SqlErrorNumbers.QueueDisabled, "disabled");
        var providerInvalidObj = new FakeSqlErrorCodeException(SqlErrorNumbers.InvalidObjectName, "missing");
        var providerPermDenied = new FakeSqlErrorCodeException(SqlErrorNumbers.ViewStatePermissionDenied, "denied");
        var providerDialog = new FakeSqlErrorCodeException(SqlErrorNumbers.DialogNotFound, "dialog gone");
        var providerBenign = new FakeSqlErrorCodeException(2627, "pk violation");

        Assert.IsTrue(SqlTransientErrorDetector.IsSqlException(providerTransient));
        Assert.IsTrue(SqlTransientErrorDetector.TryGetSqlErrorNumber(providerDeadlock, out int providerNum));
        Assert.AreEqual(SqlErrorNumbers.DeadlockVictim, providerNum);
        Assert.IsTrue(SqlTransientErrorDetector.IsTransient(providerTransient));
        Assert.IsTrue(SqlTransientErrorDetector.IsDeadlock(providerDeadlock));
        Assert.IsTrue(SqlTransientErrorDetector.IsQueueDisabled(providerQueueDisabled));
        Assert.IsTrue(SqlTransientErrorDetector.IsInvalidObjectName(providerInvalidObj));
        Assert.IsTrue(SqlTransientErrorDetector.IsPermissionDenied(providerPermDenied));
        Assert.IsTrue(SqlTransientErrorDetector.IsDialogStateError(providerDialog));
        Assert.IsTrue(SqlTransientErrorDetector.ShouldClearConnectionPool(providerTransient));
        Assert.IsFalse(SqlTransientErrorDetector.ShouldClearConnectionPool(providerDeadlock));
        Assert.IsFalse(SqlTransientErrorDetector.IsTransient(providerBenign));

        // 4. Non-SQL exception
        var nonSql = new InvalidOperationException("app failure");
        Assert.IsFalse(SqlTransientErrorDetector.IsSqlException(nonSql));
        Assert.IsFalse(SqlTransientErrorDetector.TryGetSqlErrorNumber(nonSql, out int nonSqlNum));
        Assert.AreEqual(0, nonSqlNum);
        Assert.IsFalse(SqlTransientErrorDetector.IsTransient(nonSql));
        Assert.IsFalse(SqlTransientErrorDetector.IsDeadlock(nonSql));
        Assert.IsFalse(SqlTransientErrorDetector.IsQueueDisabled(nonSql));
        Assert.IsFalse(SqlTransientErrorDetector.IsInvalidObjectName(nonSql));
        Assert.IsFalse(SqlTransientErrorDetector.IsPermissionDenied(nonSql));
        Assert.IsFalse(SqlTransientErrorDetector.IsDialogStateError(nonSql));
    }

    [TestMethod]
    public async Task DeadLetterManagementService_PeekReplayAndPurge_EnforceSingleTransactionAtomicityInMemory()
    {
        var timeProvider = new MutableTimeProvider(new DateTimeOffset(2026, 12, 15, 10, 0, 0, TimeSpan.Zero));
        var serializer = new SystemTextJsonMessageSerializer();
        var options = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        };
        TopologyModel model = TopologyModel.Build(options.ToTopologyOptions());
        EndpointTopologyModel endpoint = model.Endpoints[0];

        var topologyProvider = new StubTopologyStateProvider(model);
        var dispatcher = new RecordingDispatcher();
        var txFactory = new RecordingTransactionFactory();
        var dlqStore = new InMemoryDeadLetterQueueStore();
        var transport = new InMemoryQueueTransport();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        var dialogPool = new RecordingDialogPool();
        var dlqRouter = new DeadLetterRouter(dialogPool, timeProvider: timeProvider);

        Guid originalMessageId = Guid.CreateVersion7();
        var originalEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = originalMessageId,
            MessageType = "urn:message:orders:create:v1",
            MessageTypes = ["urn:message:orders:create:v1"],
            SchemaVersion = 1,
            SentAt = timeProvider.GetUtcNow().AddMinutes(-5),
            SourceService = model.BusInitiatorServiceUri,
            DestinationService = endpoint.ServiceUri,
            Payload = serializer.SerializePayload(new SampleOrder(99), typeof(SampleOrder)),
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.PartitionKey] = "cust-99",
                [ServiceBrokerHeaders.FaultMessage] = "boom",
                [ServiceBrokerHeaders.FaultExceptionType] = "System.InvalidOperationException",
                [ServiceBrokerHeaders.RetryCount] = "3",
                ["authorization"] = "Bearer SecretTokenValue",
            },
        };

        await dlqRouter.SendToDeadLetterAsync(
            model,
            endpoint,
            txFactory.ScratchContext,
            new ReceivedBrokerMessage(
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                model.EnvelopeMessageTypeUri,
                serializer.SerializeEnvelope(originalEnvelope),
                endpoint.ServiceUri,
                model.MessagingContractUri,
                1),
            originalEnvelope,
            DeadLetterReason.RetryExhausted,
            new FaultMetadata("System.InvalidOperationException", "Password=TopSecretValue!", null, 3, 1, "node-1"),
            TestContext.CancellationToken);

        ReadOnlyMemory<byte> validDlqBytes = dialogPool.SentPayloads[0].Body;
        dialogPool.SentPayloads.Clear();

        // 1. Peek with redaction (EnablePayloadInspection = false)
        dlqStore.Seed(
            new DeadLetterQueueEntry(Guid.NewGuid(), 1, model.DlqMessageTypeUri, validDlqBytes.ToArray()));

        var redactedService = new DeadLetterManagementService(
            topologyProvider,
            dispatcher,
            txFactory,
            dlqStore,
            transport,
            systemHandler,
            dlqRouter,
            serializer,
            Options.Create(new ManagementOptions { EnablePayloadInspection = false }),
            timeProvider);

        DeadLetterPeekResponse redactedPeek = await redactedService.PeekDeadLettersAsync("orders", 10, TestContext.CancellationToken);
        Assert.AreEqual(1, redactedPeek.Count);
        Assert.IsTrue(redactedPeek.Messages[0].PayloadRedacted);
        Assert.IsNull(redactedPeek.Messages[0].Payload);
        Assert.DoesNotContain("TopSecretValue", redactedPeek.Messages[0].FaultMessage, StringComparison.Ordinal);

        // 2. Replay happy path: 1 EndDialog system msg + 1 valid DLQ + 1 corrupt DLQ in ONE transaction
        Guid sysHandle = Guid.NewGuid();
        transport.Enqueue(new ReceivedBrokerMessage(sysHandle, sysHandle, 1, ServiceBrokerSystemMessageTypes.EndDialog, ReadOnlyMemory<byte>.Empty, endpoint.DeadLetterServiceUri, model.DlqContractUri, 1));
        transport.Enqueue(new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 2, model.DlqMessageTypeUri, validDlqBytes, endpoint.DeadLetterServiceUri, model.DlqContractUri, 2));
        transport.Enqueue(new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 3, model.DlqMessageTypeUri, "{not-valid-json"u8.ToArray(), endpoint.DeadLetterServiceUri, model.DlqContractUri, 3));

        DeadLetterReplayResponse replayResult = await redactedService.ReplayDeadLettersAsync(
            "orders",
            new DeadLetterReplayRequest { MaxCount = 10 },
            TestContext.CancellationToken);

        Assert.AreEqual(1, replayResult.ReplayedCount);
        Assert.AreEqual(1, replayResult.SkippedUnparseableCount);
        Assert.AreEqual(1, txFactory.BeginTransactionCount);
        Assert.AreEqual(1, txFactory.CommittedCount);
        Assert.AreEqual(0, txFactory.RolledBackCount);

        // Dispatched message shares the transaction, strips fault headers, preserves partition key & OriginalMessageId
        Assert.AreEqual(1, dispatcher.Sends.Count);
        Assert.AreSame(txFactory.LastContext, dispatcher.Sends[0].Transaction);
        Assert.AreEqual(endpoint.ServiceUri, dispatcher.Sends[0].TargetServiceUri);
        Assert.AreEqual("cust-99", dispatcher.Sends[0].PartitionKey);
        MessageEnvelope replayedEnv = serializer.DeserializeEnvelope(dispatcher.Sends[0].Body);
        Assert.IsFalse(replayedEnv.Headers.ContainsKey(ServiceBrokerHeaders.FaultMessage));
        Assert.IsFalse(replayedEnv.Headers.ContainsKey(ServiceBrokerHeaders.RetryCount));
        Assert.AreEqual("0", replayedEnv.Headers[ServiceBrokerHeaders.RedeliveryCount]);
        Assert.AreEqual(originalMessageId.ToString("D"), replayedEnv.Headers[ServiceBrokerHeaders.OriginalMessageId]);

        // Corrupt message was requeued verbatim back onto DLQ on the SAME transaction
        Assert.AreEqual(1, dialogPool.SentPayloads.Count);
        Assert.AreSame(txFactory.LastContext, dialogPool.SentPayloads[0].Transaction);
        Assert.AreEqual(endpoint.DeadLetterServiceUri, dialogPool.SentPayloads[0].TargetServiceUri);

        // 3. Replay rollback atomicity on failure
        transport.Enqueue(new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 4, model.DlqMessageTypeUri, validDlqBytes, endpoint.DeadLetterServiceUri, model.DlqContractUri, 4));
        txFactory.ThrowOnNextCommit = new InvalidOperationException("Simulated SQL commit failure");

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            redactedService.ReplayDeadLettersAsync("orders", new DeadLetterReplayRequest { MaxCount = 1 }, TestContext.CancellationToken));

        Assert.AreEqual(2, txFactory.BeginTransactionCount);
        Assert.AreEqual(1, txFactory.CommittedCount);
        Assert.AreEqual(1, txFactory.RolledBackCount);

        // 4. Purge happy path & rollback atomicity
        transport.Enqueue(new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 5, model.DlqMessageTypeUri, validDlqBytes, endpoint.DeadLetterServiceUri, model.DlqContractUri, 5));
        DeadLetterPurgeResponse purgeResult = await redactedService.PurgeDeadLettersAsync(
            "orders",
            new DeadLetterPurgeRequest { Confirm = true, MaxCount = 5 },
            TestContext.CancellationToken);
        Assert.AreEqual(1, purgeResult.PurgedCount);
        Assert.AreEqual(3, txFactory.BeginTransactionCount);
        Assert.AreEqual(2, txFactory.CommittedCount);
        Assert.AreEqual(1, txFactory.RolledBackCount);

        transport.Enqueue(new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 6, model.DlqMessageTypeUri, validDlqBytes, endpoint.DeadLetterServiceUri, model.DlqContractUri, 6));
        txFactory.ThrowOnNextCommit = new InvalidOperationException("Simulated purge commit failure");
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            redactedService.PurgeDeadLettersAsync(
                "orders",
                new DeadLetterPurgeRequest { Confirm = true, MaxCount = 5 },
                TestContext.CancellationToken));
        Assert.AreEqual(2, txFactory.CommittedCount);
        Assert.AreEqual(2, txFactory.RolledBackCount);
    }

    [TestMethod]
    public async Task DialogMaintenanceService_CleanupOrphanedDialogs_SharesTransactionAndRollsBackOnFailure()
    {
        var options = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        };
        TopologyModel model = TopologyModel.Build(options.ToTopologyOptions());
        var topologyProvider = new StubTopologyStateProvider(model);
        var txFactory = new RecordingTransactionFactory();
        Guid handle1 = Guid.NewGuid();
        Guid handle2 = Guid.NewGuid();
        var maintenanceStore = new FakeDialogMaintenanceStore([handle1, handle2]);
        var dialogPool = new RecordingDialogPool();

        var service = new DialogMaintenanceService(
            topologyProvider,
            txFactory,
            maintenanceStore,
            dialogPool,
            Options.Create(new ManagementOptions
            {
                ReadOnlyMode = false,
                AllowAdministrativeDialogCleanup = true,
            }));

        CleanupDialogsResponse response = await service.CleanupOrphanedDialogsAsync(
            new CleanupDialogsRequest { ConfirmForce = true, OlderThanMinutes = 30, MaxDialogs = 10 },
            TestContext.CancellationToken);

        Assert.AreEqual(2, response.CleanedUpCount);
        Assert.AreEqual(30, response.OlderThanMinutes);
        Assert.AreEqual(1, txFactory.BeginTransactionCount);
        Assert.AreEqual(1, txFactory.CommittedCount);
        Assert.AreEqual(0, txFactory.RolledBackCount);
        Assert.AreSame(txFactory.LastContext, maintenanceStore.LastTransaction);
        Assert.AreEqual(2, dialogPool.InvalidatedHandles.Count);
        Assert.AreSame(txFactory.LastContext, dialogPool.InvalidatedHandles[0].Transaction);
        Assert.AreSame(txFactory.LastContext, dialogPool.InvalidatedHandles[1].Transaction);
        Assert.AreEqual(handle1, dialogPool.InvalidatedHandles[0].Handle);
        Assert.AreEqual(handle2, dialogPool.InvalidatedHandles[1].Handle);

        // Failure inside InvalidateHandleAsync rolls back the single transaction atomically
        dialogPool.ThrowOnInvalidate = new InvalidOperationException("Simulated invalidation failure");
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            service.CleanupOrphanedDialogsAsync(
                new CleanupDialogsRequest { ConfirmForce = true, OlderThanMinutes = 30, MaxDialogs = 10 },
                TestContext.CancellationToken));

        Assert.AreEqual(2, txFactory.BeginTransactionCount);
        Assert.AreEqual(1, txFactory.CommittedCount);
        Assert.AreEqual(1, txFactory.RolledBackCount);
    }

    [TestMethod]
    public async Task BrokerGrpcService_TranslatesTransientSqlErrorCodeProviderToUnavailableWithRedactedSecrets()
    {
        var transientEx = new FakeSqlErrorCodeException(
            -2,
            "Connection timeout to Server=sql.internal;Password=UltraSecret123!;User Id=sa;");
        RpcException? mapped = BrokerGrpcService.MapToRpcException(transientEx);
        Assert.IsNotNull(mapped);
        Assert.AreEqual(StatusCode.Unavailable, mapped.StatusCode);
        Assert.DoesNotContain("UltraSecret123!", mapped.Status.Detail, StringComparison.Ordinal);

        Assert.IsNull(BrokerGrpcService.MapToRpcException(new FakeSqlErrorCodeException(2627, "PK violation")));

        // End-to-end gRPC Send invocation exercising ISqlErrorCodeProvider catch translation
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var topologyProvider = new StubTopologyStateProvider(model);
        var failingDispatcher = new RecordingDispatcher { ThrowOnSendAsync = transientEx };
        var txFactory = new RecordingTransactionFactory();
        var transport = new InMemoryQueueTransport();
        var serializer = new SystemTextJsonMessageSerializer();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        var dialogPool = new RecordingDialogPool();
        var subscriptions = new StubSubscriptionRegistry();
        var dlqRouter = new DeadLetterRouter(dialogPool);
        var retryScheduler = new DelayedRetryScheduler(new StubDelayedRetryStore(), transport, serializer);
        var poisonGuard = new PoisonMessageGuard();
        using var pipelineState = new ReceivePipelineState(options);
        var settlementProcessor = new MessageSettlementProcessor(
            topologyProvider,
            transport,
            failingDispatcher,
            new StubScheduledMessageService(),
            options,
            serializer,
            dlqRouter,
            retryScheduler,
            poisonGuard,
            pipelineState,
            new BrokerAuthorizer(new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions())), NullLogger<BrokerAuthorizer>.Instance));
        var receiveWorker = new EndpointReceiveWorker(
            topologyProvider,
            txFactory,
            transport,
            options,
            serializer,
            systemHandler,
            poisonGuard,
            settlementProcessor,
            pipelineState);
        var coordinator = new EndpointReceiveCoordinator(
            topologyProvider,
            pipelineState,
            receiveWorker,
            options,
            new StubHostLifetime());

        var grpcService = new BrokerGrpcService(
            topologyProvider,
            failingDispatcher,
            new StubScheduledMessageService(),
            subscriptions,
            new StubRequestCoordinator(),
            coordinator,
            options,
            serializer);

        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:create:v1",
            MessageTypes = ["urn:message:orders:create:v1"],
            SchemaVersion = 1,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = model.BusInitiatorServiceUri,
            DestinationService = model.Endpoints[0].ServiceUri,
            Payload = serializer.SerializePayload(new SampleOrder(1), typeof(SampleOrder)),
        };

        var request = new ServiceAsm::ServiceBroker.Net.Protocol.V1.SendRequest
        {
            Message = new ServiceAsm::ServiceBroker.Net.Protocol.V1.OutgoingMessage
            {
                EndpointName = "orders",
                EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(serializer.SerializeEnvelope(envelope)),
            },
        };

        RpcException rpcEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            grpcService.Send(request, new FakeServerCallContext(TestContext.CancellationToken)));
        Assert.AreEqual(StatusCode.Unavailable, rpcEx.StatusCode);
        Assert.DoesNotContain("UltraSecret123!", rpcEx.Status.Detail, StringComparison.Ordinal);
    }

    private static SqlException CreateSqlException(params int[] errorNumbers)
    {
        ConstructorInfo? errorCtor = typeof(SqlError)
            .GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)
            .FirstOrDefault(c => c.GetParameters().Length >= 7 && c.GetParameters()[0].ParameterType == typeof(int));
        Assert.IsNotNull(errorCtor, "Expected internal SqlError constructor.");

        ConstructorInfo collectionCtor = typeof(SqlErrorCollection)
            .GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic, null, Type.EmptyTypes, null)!;
        var collection = (SqlErrorCollection)collectionCtor.Invoke(null);
        MethodInfo addMethod = typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic)!;

        ParameterInfo[] parameters = errorCtor.GetParameters();
        foreach (int errorNumber in errorNumbers)
        {
            var args = new object?[parameters.Length];
            args[0] = errorNumber;
            args[1] = (byte)0;
            args[2] = (byte)16;
            args[3] = "localhost";
            args[4] = $"Simulated SQL error {errorNumber}";
            args[5] = "proc";
            args[6] = 1;
            for (int i = 7; i < parameters.Length; i++)
            {
                args[i] = parameters[i].ParameterType.IsValueType
                    ? Activator.CreateInstance(parameters[i].ParameterType)
                    : null;
            }

            var sqlError = (SqlError)errorCtor.Invoke(args);
            addMethod.Invoke(collection, [sqlError]);
        }

        MethodInfo createException = typeof(SqlException).GetMethod(
            "CreateException",
            BindingFlags.Static | BindingFlags.NonPublic,
            null,
            [typeof(SqlErrorCollection), typeof(string)],
            null)!;
        return (SqlException)createException.Invoke(null, [collection, "16.0.0"])!;
    }

    private static void AssertConstantMatches(Type declaringType, string fieldName, object expectedValue)
    {
        FieldInfo? field = declaringType.GetField(fieldName, BindingFlags.Public | BindingFlags.Static);
        Assert.IsNotNull(field, $"Expected public static constant {declaringType.Name}.{fieldName} to exist.");
        Assert.IsTrue(field.IsLiteral, $"Expected {declaringType.Name}.{fieldName} to be a compile-time constant.");
        Assert.AreEqual(expectedValue, field.GetRawConstantValue());
    }

    private sealed class CaptureLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue((logLevel, eventId, formatter(state, exception)));
        }
    }

    private sealed record SampleOrder(int OrderId);

    private sealed class FakeSqlErrorCodeException(int sqlErrorNumber, string message)
        : Exception(message), ISqlErrorCodeProvider
    {
        public int SqlErrorNumber { get; } = sqlErrorNumber;
    }

    private sealed class MutableTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        private readonly DateTimeOffset _utcNow = utcNow;

        public override DateTimeOffset GetUtcNow() => _utcNow;
    }

    private sealed class StubTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "ut-instance";

        public ITopologyModel CurrentModel => model;

        public bool IsInitialized => true;

        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(model.Endpoints[0]);

        public string ResolveTargetServiceUri(string endpointName) =>
            model.Endpoints[0].ServiceUri;

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class RecordingTransactionContext(RecordingTransactionFactory owner) : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            if (owner.ThrowOnNextCommit is not null)
            {
                Exception ex = owner.ThrowOnNextCommit;
                owner.ThrowOnNextCommit = null;
                throw ex;
            }

            owner.CommittedCount++;
            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            owner.RolledBackCount++;
            return Task.CompletedTask;
        }

        public Task SafeRollbackAsync()
        {
            owner.RolledBackCount++;
            return Task.CompletedTask;
        }

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingTransactionFactory : IBrokerTransactionFactory
    {
        public RecordingTransactionContext ScratchContext { get; }

        public RecordingTransactionFactory()
        {
            ScratchContext = new RecordingTransactionContext(this);
        }

        public int BeginTransactionCount { get; private set; }

        public int CommittedCount { get; set; }

        public int RolledBackCount { get; set; }

        public RecordingTransactionContext? LastContext { get; private set; }

        public Exception? ThrowOnNextCommit { get; set; }

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(
            bool ensureXactAbortOff = false,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default)
        {
            BeginTransactionCount++;
            LastContext = new RecordingTransactionContext(this);
            return ValueTask.FromResult<IBrokerTransactionContext>(LastContext);
        }

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            BeginTransactionAsync(cancellationToken);

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            action(ScratchContext, cancellationToken);

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            action(ScratchContext, cancellationToken);
    }

    private sealed class InMemoryDeadLetterQueueStore : IDeadLetterQueueStore
    {
        private readonly List<DeadLetterQueueEntry> _entries = [];

        public void Seed(DeadLetterQueueEntry entry) => _entries.Add(entry);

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
            var matched = new List<DeadLetterQueueEntry>();
            int scanned = 0;
            long scannedBytes = 0;
            bool hasMore = false;

            foreach (DeadLetterQueueEntry entry in _entries)
            {
                if (!string.Equals(entry.MessageTypeName, deadLetterMessageTypeUri, StringComparison.Ordinal))
                {
                    continue;
                }

                if (matched.Count >= maxMatches || scanned >= maxScanCount)
                {
                    hasMore = true;
                    break;
                }

                long bodyBytes = entry.MessageBody.LongLength;
                if (scanned > 0 && (bodyBytes > maxScanBytes || scannedBytes > maxScanBytes - bodyBytes))
                {
                    hasMore = true;
                    break;
                }

                scanned++;
                scannedBytes += bodyBytes;
                if (predicate is null || predicate(entry))
                {
                    matched.Add(entry);
                }
            }

            return Task.FromResult(new DeadLetterPeekBatch(matched, scanned, hasMore));
        }

        public Task<bool> ServiceExistsAsync(
            IBrokerTransactionContext transaction,
            string serviceUri,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }

    private sealed class InMemoryQueueTransport : IServiceBrokerTransport
    {
        private readonly Queue<ReceivedBrokerMessage> _messages = new();

        public void Enqueue(ReceivedBrokerMessage message) => _messages.Enqueue(message);

        public Task<Guid> BeginDialogAsync(
            IBrokerTransactionContext transaction,
            string initiatorServiceUri,
            string targetServiceUri,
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
            int batchSize = 1,
            int waitTimeoutMs = 5_000,
            CancellationToken cancellationToken = default)
        {
            var batch = new List<ReceivedBrokerMessage>(batchSize);
            while (batch.Count < batchSize && _messages.TryDequeue(out ReceivedBrokerMessage? msg))
            {
                batch.Add(msg);
            }

            return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>(batch);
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

    private sealed class RecordingDispatcher : IBrokerMessageDispatcher
    {
        public List<(IBrokerTransactionContext Transaction, string TargetServiceUri, ReadOnlyMemory<byte> Body, string? PartitionKey)> Sends { get; } = [];

        public Exception? ThrowOnSendAsync { get; set; }

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            if (ThrowOnSendAsync is not null)
            {
                throw ThrowOnSendAsync;
            }

            return Task.CompletedTask;
        }

        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            Sends.Add((transaction, targetServiceUri, envelopeUtf8Bytes, partitionKey));
            return Task.CompletedTask;
        }

        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));

        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
    }

    private sealed class RecordingDialogPool : IDialogPool
    {
        public List<(IBrokerTransactionContext Transaction, string TargetServiceUri, ReadOnlyMemory<byte> Body)> SentPayloads { get; } = [];

        public List<(Guid Handle, IBrokerTransactionContext? Transaction)> InvalidatedHandles { get; } = [];

        public Exception? ThrowOnInvalidate { get; set; }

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
            SentPayloads.Add((transaction, targetServiceUri, messageBody));
            return Task.CompletedTask;
        }

        public Task InvalidateHandleAsync(
            string schemaName,
            Guid conversationHandle,
            IBrokerTransactionContext? transaction = null,
            CancellationToken cancellationToken = default)
        {
            if (ThrowOnInvalidate is not null)
            {
                Exception ex = ThrowOnInvalidate;
                ThrowOnInvalidate = null;
                throw ex;
            }

            InvalidatedHandles.Add((conversationHandle, transaction));
            return Task.CompletedTask;
        }

        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class FakeDialogMaintenanceStore(IReadOnlyList<Guid> handlesToReturn) : IDialogMaintenanceStore
    {
        public IBrokerTransactionContext? LastTransaction { get; private set; }

        public Task<IReadOnlyList<Guid>> CleanupStaleDialogsAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string servicePrefix,
            int olderThanMinutes,
            int maxDialogs,
            CancellationToken cancellationToken = default)
        {
            LastTransaction = transaction;
            return Task.FromResult(handlesToReturn);
        }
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

    private sealed class StubRequestCoordinator : IRequestCoordinator
    {
        public string? ReplyQueueName => null;

        public string? ReplyServiceUri => null;

        public bool IsDynamicReplyEndpoint => false;

        public Task<BrokerRequestResult> SendRequestAsync(string? destinationEndpoint, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class StubDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.FromResult<DelayedRetryEntry?>(null);
    }

    private sealed class StubHostLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;

        public CancellationToken ApplicationStopping => CancellationToken.None;

        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication()
        {
        }
    }

    private sealed class FakeServerCallContext(CancellationToken cancellationToken) : ServerCallContext
    {
        private readonly Metadata _requestHeaders = [];
        private readonly Metadata _responseTrailers = [];
        private readonly AuthContext _authContext = new(null, new Dictionary<string, List<AuthProperty>>());

        protected override string MethodCore => "/servicebroker.v1.BrokerService/Send";

        protected override string HostCore => "localhost";

        protected override string PeerCore => "127.0.0.1";

        protected override DateTime DeadlineCore => DateTime.MaxValue;

        protected override Metadata RequestHeadersCore => _requestHeaders;

        protected override CancellationToken CancellationTokenCore => cancellationToken;

        protected override Metadata ResponseTrailersCore => _responseTrailers;

        protected override Status StatusCore { get; set; }

        protected override WriteOptions? WriteOptionsCore { get; set; }

        protected override AuthContext AuthContextCore => _authContext;

        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) =>
            throw new NotSupportedException();

        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) =>
            Task.CompletedTask;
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
