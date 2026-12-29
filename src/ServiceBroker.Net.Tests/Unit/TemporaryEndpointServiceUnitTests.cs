using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests covering Wave 2 of Feature #10 (Temporary / Per-Instance Fan-Out Endpoints).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class TemporaryEndpointServiceUnitTests
{
    private const string SchemaName = "sb";
    private const string ServicePrefix = "//servicebroker.net";
    private const string TempSlug = "tmp-cache-sync-0123456789ab";
    private const string DurableSlug = "orders";
    private const string CustomDlqSlug = "central-errors";

    [TestMethod]
    public void ProvisioningScriptAndLeastPrivilegeGrantsMatchContract()
    {
        var topologyOptions = new TopologyOptions();
        topologyOptions.Endpoints.Add(new EndpointTopologyDefinition(DurableSlug));
        TopologyModel model = TopologyModel.Build(topologyOptions);

        Assert.AreEqual(6, TopologyModel.CurrentSchemaVersion);
        Assert.AreEqual("2.5.0", TopologyModel.LibraryVersion);
        Assert.IsTrue(model.MetadataTables.Contains(TopologyModel.TemporaryEndpointsTableName, StringComparer.Ordinal));

        string script = TopologyScriptGenerator.GenerateProvisioningScript(model);
        StringAssert.Contains(script, "CREATE TABLE [sb].[TemporaryEndpoints]", StringComparison.Ordinal);
        StringAssert.Contains(script, "IX_sb_TemporaryEndpoints_State_ExpiresAtUtc", StringComparison.Ordinal);
        StringAssert.Contains(script, "Schema v6", StringComparison.Ordinal);
        Assert.IsFalse(script.Contains("WITH CLEANUP", StringComparison.OrdinalIgnoreCase));

        string defaultGrants = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, "sb_runtime");
        StringAssert.Contains(defaultGrants, "GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TemporaryEndpoints] TO [sb_runtime];", StringComparison.Ordinal);
        Assert.IsFalse(defaultGrants.Contains("CREATE QUEUE", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(defaultGrants.Contains("CREATE SERVICE", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(defaultGrants.Contains("ALTER ON SCHEMA", StringComparison.OrdinalIgnoreCase));

        string ddlGrants = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(
            model,
            "sb_runtime",
            includeDlqReceiveGrant: true,
            includeTemporaryEndpointDdlGrants: true);
        StringAssert.Contains(ddlGrants, "GRANT CREATE QUEUE TO [sb_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(ddlGrants, "GRANT CREATE SERVICE TO [sb_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(ddlGrants, "GRANT ALTER ON SCHEMA::[sb] TO [sb_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(ddlGrants, "GRANT REFERENCES ON CONTRACT::[//servicebroker.net/v1/contracts/messaging] TO [sb_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(ddlGrants, "GRANT REFERENCES ON CONTRACT::[//servicebroker.net/v1/contracts/dlq] TO [sb_runtime];", StringComparison.Ordinal);
    }

    [TestMethod]
    public void TemporaryEndpointDdlScriptsRespectDlqOptionAndLockTimeout()
    {
        var model = TopologyModel.Build(new TopologyOptions());
        EndpointTopologyModel withoutDlq = TopologyModel.BuildTemporaryEndpointModel(
            ServicePrefix,
            TempSlug,
            enableNativePoisonMessageHandling: true,
            enableDeadLetterQueue: false);
        EndpointTopologyModel withDlq = TopologyModel.BuildTemporaryEndpointModel(
            ServicePrefix,
            TempSlug,
            enableNativePoisonMessageHandling: true,
            enableDeadLetterQueue: true);

        Assert.IsTrue(withoutDlq.IsTemporary);
        Assert.IsFalse(withoutDlq.HasDeadLetterQueue);
        Assert.AreEqual(ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel, withoutDlq.MetricEndpointName);
        Assert.AreEqual(0, model.Endpoints.Count);

        IReadOnlyList<string> createWithoutDlq = TopologyScriptGenerator.GenerateTemporaryEndpointCreateStatements(model, withoutDlq);
        Assert.AreEqual(2, createWithoutDlq.Count);
        Assert.IsFalse(createWithoutDlq.Any(static s => s.Contains("_dlq", StringComparison.OrdinalIgnoreCase)));

        IReadOnlyList<string> createWithDlq = TopologyScriptGenerator.GenerateTemporaryEndpointCreateStatements(model, withDlq);
        Assert.AreEqual(4, createWithDlq.Count);
        Assert.IsTrue(createWithDlq.Any(static s => s.Contains($"q_{TempSlug.Replace('-', '_')}_dlq", StringComparison.Ordinal)));

        string dropScript = TopologyScriptGenerator.GenerateTemporaryEndpointDropStatement(
            SchemaName,
            withDlq.QueueName,
            withDlq.ServiceUri,
            withDlq.DeadLetterQueueName,
            withDlq.DeadLetterServiceUri);
        StringAssert.Contains(dropScript, "SET LOCK_TIMEOUT 3000;", StringComparison.Ordinal);
        StringAssert.Contains(dropScript, $"DROP SERVICE [{withDlq.ServiceUri}];", StringComparison.Ordinal);
        StringAssert.Contains(dropScript, $"DROP QUEUE [sb].[{withDlq.QueueName}];", StringComparison.Ordinal);
        StringAssert.Contains(dropScript, $"DROP SERVICE [{withDlq.DeadLetterServiceUri}];", StringComparison.Ordinal);
        StringAssert.Contains(dropScript, $"DROP QUEUE [sb].[{withDlq.DeadLetterQueueName}];", StringComparison.Ordinal);
        Assert.IsFalse(dropScript.Contains("WITH CLEANUP", StringComparison.OrdinalIgnoreCase));
    }

    [TestMethod]
    public async Task RegisterAsync_EnforcesAllowTemporaryEndpointDdlUnderValidateOnlyAndNone()
    {
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));

        foreach (ProvisioningMode mode in new[] { ProvisioningMode.ValidateOnly, ProvisioningMode.None })
        {
            var manager = CreateManager(
                options =>
                {
                    options.ProvisioningMode = mode;
                    options.AllowTemporaryEndpointDdl = false;
                },
                logger: loggerFactory.CreateLogger<TemporaryEndpointManager>());

            TopologyValidationException ex = await Assert.ThrowsExactlyAsync<TopologyValidationException>(() =>
                manager.RegisterAsync(TempSlug, "inst-1", "app", 60, true, false, principal: null));

            RpcException? rpcEx = BrokerGrpcService.MapToRpcException(ex);
            Assert.IsNotNull(rpcEx);
            Assert.AreEqual(StatusCode.FailedPrecondition, rpcEx.StatusCode);
        }

        Assert.IsTrue(
            loggerProvider.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TemporaryEndpointDdlRejected));

        TemporaryEndpointManager allowedValidateOnly = CreateManager(options =>
        {
            options.ProvisioningMode = ProvisioningMode.ValidateOnly;
            options.AllowTemporaryEndpointDdl = true;
        });
        EndpointTopologyModel created = await allowedValidateOnly.RegisterAsync(TempSlug, "inst-1", "app", 60, true, false, null);
        Assert.AreEqual(TempSlug, created.EndpointName);

        TemporaryEndpointManager autoCreate = CreateManager(options =>
        {
            options.ProvisioningMode = ProvisioningMode.AutoCreate;
            options.AllowTemporaryEndpointDdl = false;
        });
        EndpointTopologyModel autoCreated = await autoCreate.RegisterAsync(TempSlug, "inst-1", "app", 60, true, false, null);
        Assert.AreEqual(TempSlug, autoCreated.EndpointName);
    }

    [TestMethod]
    public async Task RegisterAsync_EnforcesMaxCapAcrossActiveAndDrainingAndAllowsSameOwnerRenewalAtCap()
    {
        var store = new InMemoryTemporaryEndpointStore();
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var manager = CreateManager(
            options => options.MaxTemporaryEndpoints = 2,
            store: store,
            logger: loggerFactory.CreateLogger<TemporaryEndpointManager>());

        const string slugA = "tmp-svc-a-000000000001";
        const string slugB = "tmp-svc-b-000000000002";
        const string slugC = "tmp-svc-c-000000000003";

        await manager.RegisterAsync(slugA, "inst-a", "app", 60, true, false, null);
        await manager.RegisterAsync(slugB, "inst-b", "app", 60, true, false, null);

        // Idempotent renewal by same owner succeeds at cap.
        EndpointTopologyModel renewed = await manager.RegisterAsync(slugA, "inst-a", "app", 120, true, false, null);
        Assert.AreEqual(slugA, renewed.EndpointName);

        // Mark B draining — still counts toward cap.
        await store.MarkDrainingAsync(SchemaName, slugB);

        TemporaryEndpointLimitExceededException limitEx = await Assert.ThrowsExactlyAsync<TemporaryEndpointLimitExceededException>(() =>
            manager.RegisterAsync(slugC, "inst-c", "app", 60, true, false, null));
        Assert.AreEqual(2, limitEx.MaxTemporaryEndpoints);
        Assert.IsTrue(
            loggerProvider.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TemporaryEndpointLimitReached));

        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(limitEx);
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.ResourceExhausted, rpcEx.StatusCode);
    }

    [TestMethod]
    public async Task RegisterAsync_RejectsDurableEndpointCollision()
    {
        var topologyOptions = new TopologyOptions();
        topologyOptions.Endpoints.Add(new EndpointTopologyDefinition(DurableSlug));
        var model = TopologyModel.Build(topologyOptions);
        var manager = CreateManager(model: model);

        ServiceBrokerConfigurationException ex = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
            manager.RegisterAsync(DurableSlug, "inst-1", "app", 60, true, false, null));

        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(ex);
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.InvalidArgument, rpcEx.StatusCode);
    }

    [TestMethod]
    public async Task OwnershipChecks_DenyCrossPrincipalAndCrossInstanceTakeover()
    {
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var manager = CreateManager(logger: loggerFactory.CreateLogger<TemporaryEndpointManager>());

        var principalA = new BrokerPrincipal(true, "svc-a", "Bearer", new HashSet<string>(StringComparer.OrdinalIgnoreCase));
        var principalB = new BrokerPrincipal(true, "svc-b", "Bearer", new HashSet<string>(StringComparer.OrdinalIgnoreCase));

        await manager.RegisterAsync(TempSlug, "inst-a", "app", 60, true, false, principalA);

        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
            manager.UnregisterAsync(TempSlug, "inst-a", principalB));

        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
            manager.UnregisterAsync(TempSlug, "inst-other", principalA));

        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
            manager.RegisterAsync(TempSlug, "inst-a", "app", 60, true, false, principalB));

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
            manager.RegisterAsync(TempSlug, "inst-other", "app", 60, true, false, principalA));

        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
            manager.TryResolveActiveEndpointAsync(TempSlug, "inst-a", principalB));

        Assert.IsTrue(
            loggerProvider.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TemporaryEndpointOwnershipDenied));

        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(new BrokerAuthorizationException("denied"));
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.PermissionDenied, rpcEx.StatusCode);
    }

    [TestMethod]
    public async Task RegisterAsync_RenewedReconcilesPoisonHandlingAndLookupReturnsRealQueueValue()
    {
        var store = new InMemoryTemporaryEndpointStore();
        var manager = CreateManager(store: store);

        EndpointTopologyModel created = await manager.RegisterAsync(TempSlug, "inst-a", "app", 60, enableNativePoisonHandling: true, enableDeadLetterQueue: true, principal: null);
        Assert.IsTrue(created.EnableNativePoisonMessageHandling);
        Assert.IsTrue(store.QueuePoisonStates[created.QueueName]);

        // Fresh manager (cold cache) must resolve the real queue value (true), not hardcoded false.
        var coldManager = CreateManager(store: store);
        (EndpointTopologyModel Endpoint, TimeSpan OrphanTtl)? resolved = await coldManager.TryResolveActiveEndpointAsync(TempSlug, "inst-a", null);
        Assert.IsNotNull(resolved);
        Assert.IsTrue(resolved.Value.Endpoint.EnableNativePoisonMessageHandling);

        // Renew true -> false reconciles queue and returns false.
        EndpointTopologyModel renewedOff = await manager.RegisterAsync(TempSlug, "inst-a", "app", 60, enableNativePoisonHandling: false, enableDeadLetterQueue: true, principal: null);
        Assert.IsFalse(renewedOff.EnableNativePoisonMessageHandling);
        Assert.IsFalse(store.QueuePoisonStates[created.QueueName]);

        // Renew false -> true when deferred returns the real live value (false).
        store.DeferNextPoisonReconcile = true;
        EndpointTopologyModel renewedDeferred = await manager.RegisterAsync(TempSlug, "inst-a", "app", 60, enableNativePoisonHandling: true, enableDeadLetterQueue: true, principal: null);
        Assert.IsFalse(renewedDeferred.EnableNativePoisonMessageHandling);
        Assert.IsFalse(store.QueuePoisonStates[created.QueueName]);

        // Subsequent non-deferred renew false -> true updates both queue and model.
        EndpointTopologyModel renewedOn = await manager.RegisterAsync(TempSlug, "inst-a", "app", 60, enableNativePoisonHandling: true, enableDeadLetterQueue: true, principal: null);
        Assert.IsTrue(renewedOn.EnableNativePoisonMessageHandling);
        Assert.IsTrue(store.QueuePoisonStates[created.QueueName]);
    }

    [TestMethod]
    public async Task Teardown_ExecutesSixStepsInOrderDefersOnBusyDropAndReapsOnRetry()
    {
        var steps = new List<string>();
        var fakeTime = new ManualTimeProvider(new DateTimeOffset(2026, 12, 25, 12, 0, 0, TimeSpan.Zero));
        var store = new InMemoryTemporaryEndpointStore(steps) { DropSucceeds = false };
        var subscriptions = new RecordingSubscriptionRegistry(steps);
        var dialogPool = new RecordingDialogPool(steps);
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));

        var manager = CreateManager(
            store: store,
            subscriptionRegistry: subscriptions,
            dialogPool: dialogPool,
            logger: loggerFactory.CreateLogger<TemporaryEndpointManager>(),
            timeProvider: fakeTime);

        await manager.RegisterAsync(TempSlug, "inst-1", "app", 60, true, enableDeadLetterQueue: true, null);

        (bool unregistered, bool deferredDrop) = await manager.UnregisterAsync(TempSlug, "inst-1", null);
        Assert.IsTrue(unregistered);
        Assert.IsTrue(deferredDrop);

        CollectionAssert.AreEqual(
            new[]
            {
                $"mark_draining:{TempSlug}",
                $"delete_subs:{ServicePrefix}/services/{TempSlug}",
                $"retire_dialog:{ServicePrefix}/services/{TempSlug}",
                $"retire_dialog:{ServicePrefix}/services/{TempSlug}/dlq",
                $"drain_end:{TempSlug}",
                $"try_drop:{TempSlug}",
            },
            steps);

        TemporaryEndpointRecord? stillDraining = await store.GetByNameAsync(SchemaName, TempSlug);
        Assert.IsNotNull(stillDraining);
        Assert.IsTrue(stillDraining.IsDraining);
        Assert.IsTrue(
            loggerProvider.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TemporaryEndpointDropDeferred));

        // Retry once SQL lock clears.
        steps.Clear();
        store.DropSucceeds = true;
        int reaped = await manager.ReapExpiredAndDrainingAsync();
        Assert.AreEqual(1, reaped);
        Assert.IsNull(await store.GetByNameAsync(SchemaName, TempSlug));
        CollectionAssert.Contains(steps, $"delete_row:{TempSlug}");
        Assert.IsTrue(
            loggerProvider.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TemporaryEndpointOrphanReaped));
    }

    [TestMethod]
    public async Task DeadLetterRouter_SkipsWriteWhenDlqDisabledHonorsCustomEndpointAndPreservesFaults()
    {
        var dialogPool = new RecordingDialogPool();
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var router = new DeadLetterRouter(dialogPool, loggerFactory.CreateLogger<DeadLetterRouter>());
        var model = TopologyModel.Build(new TopologyOptions());
        var tx = new NoOpTransactionContext();
        var received = new ReceivedBrokerMessage(
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: Guid.CreateVersion7(),
            MessageSequenceNumber: 1,
            MessageTypeName: model.EnvelopeMessageTypeUri,
            MessageBody: "{}"u8.ToArray(),
            ServiceName: $"{ServicePrefix}/services/{TempSlug}",
            ContractName: model.MessagingContractUri,
            QueuingOrder: 1);
        var fault = new FaultMetadata("System.InvalidOperationException", "boom", null, 1, 0, "host");

        EndpointTopologyModel noDlqEndpoint = TopologyModel.BuildTemporaryEndpointModel(
            ServicePrefix,
            TempSlug,
            enableDeadLetterQueue: false);

        await router.SendToDeadLetterAsync(model, noDlqEndpoint, tx, received, null, DeadLetterReason.NonRetryableException, fault);
        Assert.AreEqual(0, router.DeadLetteredCount);
        Assert.AreEqual(0, dialogPool.SentTargets.Count);
        Assert.IsTrue(
            loggerProvider.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TemporaryEndpointDeadLetterSkipped));

        // Feature #08 CustomErrorEndpoint still routes even when local DLQ is disabled.
        EndpointTopologyModel customEndpoint = TopologyModel.BuildTemporaryEndpointModel(
            ServicePrefix,
            TempSlug,
            enableDeadLetterQueue: false,
            deadLetterEndpoint: CustomDlqSlug);

        await router.SendToDeadLetterAsync(model, customEndpoint, tx, received, null, DeadLetterReason.NonRetryableException, fault);
        Assert.AreEqual(1, router.DeadLetteredCount);
        Assert.AreEqual(1, dialogPool.SentTargets.Count);
        Assert.AreEqual($"{ServicePrefix}/services/{CustomDlqSlug}/dlq", dialogPool.SentTargets[0]);

        // Feature #09 PublishFaults still executes atomically on DLQ-less temporary endpoint.
        var dispatcher = new RecordingDispatcher();
        var serializer = new SystemTextJsonMessageSerializer();
        var settlementOptions = Options.Create(new SqlServerTransportOptions { ConnectionString = "Server=localhost;Database=sb;" });
        var processor = new MessageSettlementProcessor(
            new StaticTopologyStateProvider(model),
            new NoOpTransport(),
            dispatcher,
            new NoOpScheduledMessageService(),
            settlementOptions,
            serializer,
            router,
            new DelayedRetryScheduler(new NoOpDelayedRetryStore(), new NoOpTransport(), serializer),
            new PoisonMessageGuard(),
            new ReceivePipelineState(settlementOptions),
            new AllowAllAuthorizer());

        const string originalMessageUrn = "urn:message:orders:order-submitted:v1";
        string faultMessageUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(originalMessageUrn);
        var originalEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = originalMessageUrn,
            MessageTypes = [originalMessageUrn],
            ConversationId = Guid.CreateVersion7(),
            SourceService = "//servicebroker.net/services/client",
            DestinationService = noDlqEndpoint.ServiceUri,
            SentAt = DateTimeOffset.UtcNow,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = System.Text.Json.JsonDocument.Parse("{}").RootElement.Clone(),
        };
        ReadOnlyMemory<byte> originalBytes = serializer.SerializeEnvelope(originalEnvelope);
        var originalMsg = received with { MessageBody = originalBytes };

        var faultEnvelope = originalEnvelope with
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = faultMessageUrn,
            MessageTypes = [faultMessageUrn],
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
            },
        };
        ReadOnlyMemory<byte> faultBytes = serializer.SerializeEnvelope(faultEnvelope);
        var nack = new DeliveryNackPayload(
            DeliveryId: "d-1",
            Action: DeliveryNackAction.DeadLetter,
            ExceptionType: "System.InvalidOperationException",
            FaultMessage: "boom",
            FaultErrorCode: string.Empty,
            DelaySeconds: 0,
            RetryAttempts: 1,
            DeadLetterReason: (int)DeadLetterReason.NonRetryableException,
            StackTrace: string.Empty,
            ClientHostName: "host",
            FaultPublishes: [new DownstreamPublishItem(faultEnvelope.MessageTypes, null, faultBytes, faultEnvelope)]);

        SettlementOutcome outcome = await processor.ProcessSettlementAsync(
            noDlqEndpoint,
            tx,
            originalMsg,
            originalEnvelope,
            redeliveryAttempt: 0,
            savepointName: "sb_msg_0",
            deliveryId: "d-1",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.Nack, Ack: null, Nack: nack),
            new CreditWindow(1),
            new HashSet<Guid>(),
            CancellationToken.None);

        Assert.IsTrue(outcome.CommitMessage);
        Assert.IsFalse(outcome.RollbackOuterTransaction);
        Assert.AreEqual(1, dispatcher.PublishedCount);
        Assert.AreEqual(1, router.DeadLetteredCount);
    }

    [TestMethod]
    public async Task Metrics_CollapseTemporaryEndpointsToBoundedTmpWildcard()
    {
        var recordedDestinations = new List<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name is "servicebroker.messages.dead_lettered"
                    or "servicebroker.poison.quarantined"
                    or "servicebroker.leases.expired"
                    or "servicebroker.faults.published"
                    or "servicebroker.messages.received")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName && tag.Value is string dest)
                {
                    recordedDestinations.Add(dest);
                }
            }
        });
        listener.Start();

        var dialogPool = new RecordingDialogPool();
        var router = new DeadLetterRouter(dialogPool);
        var model = TopologyModel.Build(new TopologyOptions());
        EndpointTopologyModel tempWithDlq = TopologyModel.BuildTemporaryEndpointModel(
            ServicePrefix,
            TempSlug,
            enableDeadLetterQueue: true);

        await router.SendToDeadLetterAsync(
            model,
            tempWithDlq,
            new NoOpTransactionContext(),
            new ReceivedBrokerMessage(Guid.CreateVersion7(), Guid.CreateVersion7(), 1, model.EnvelopeMessageTypeUri, "{}"u8.ToArray(), tempWithDlq.ServiceUri, model.MessagingContractUri, 1),
            null,
            DeadLetterReason.NonRetryableException,
            new FaultMetadata("System.Exception", "err", null, 0, 0, "h"));

        ServiceBrokerMetrics.RecordMessageReceived(tempWithDlq.MetricEndpointName, ServiceBrokerDiagnostics.Components.Service);
        ServiceBrokerMetrics.RecordPoisonQuarantined(tempWithDlq.MetricEndpointName);
        ServiceBrokerMetrics.RecordLeaseExpired(tempWithDlq.MetricEndpointName);
        ServiceBrokerMetrics.RecordFaultPublished(tempWithDlq.MetricEndpointName, ServiceBrokerDiagnostics.Components.Service);

        Assert.IsGreaterThanOrEqualTo(5, recordedDestinations.Count);
        Assert.IsTrue(recordedDestinations.All(static d => d == ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel));
        Assert.IsFalse(recordedDestinations.Contains(TempSlug));
    }

    [TestMethod]
    public void OptionsValidator_RejectsInvalidTemporaryEndpointBounds()
    {
        var validator = new SqlServerTransportOptionsValidator();

        SqlServerTransportOptions baseOptions = CreateValidOptions();
        baseOptions.MaxTemporaryEndpoints = 0;
        Assert.IsTrue(validator.Validate(null, baseOptions).Failed);

        baseOptions = CreateValidOptions();
        baseOptions.MaxTemporaryEndpoints = 5000;
        Assert.IsTrue(validator.Validate(null, baseOptions).Failed);

        baseOptions = CreateValidOptions();
        baseOptions.TemporaryEndpointReaperInterval = TimeSpan.FromMilliseconds(100);
        Assert.IsTrue(validator.Validate(null, baseOptions).Failed);

        baseOptions = CreateValidOptions();
        baseOptions.MaxTemporaryEndpointTtl = TimeSpan.FromMilliseconds(500);
        Assert.IsTrue(validator.Validate(null, baseOptions).Failed);

        baseOptions = CreateValidOptions();
        baseOptions.MaxTemporaryEndpointTtl = TimeSpan.FromHours(25);
        Assert.IsTrue(validator.Validate(null, baseOptions).Failed);

        Assert.IsTrue(validator.Validate(null, CreateValidOptions()).Succeeded);
    }

    [TestMethod]
    public async Task RegisterAsync_DdlFailure_DropsObjectsBeforeDeleteOrMarksDrainingWhenDropFailsOrThrows()
    {
        // Case 1: TryDropObjectsAsync returns true -> deletes tracking row.
        var stepsDropped = new List<string>();
        var storeDropped = new InMemoryTemporaryEndpointStore(stepsDropped)
        {
            ProvisioningException = new InvalidOperationException("DDL boom"),
            DropSucceeds = true,
        };
        TemporaryEndpointManager managerDropped = CreateManager(store: storeDropped);

        InvalidOperationException ex1 = await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            managerDropped.RegisterAsync(TempSlug, "inst-1", "app", 60, true, enableDeadLetterQueue: true, null));
        Assert.AreEqual("DDL boom", ex1.Message);
        CollectionAssert.AreEqual(new[] { $"try_drop:{TempSlug}", $"delete_row:{TempSlug}" }, stepsDropped);
        Assert.IsNull(await storeDropped.GetByNameAsync(SchemaName, TempSlug));

        // Case 2: TryDropObjectsAsync returns false -> marks row Draining for reaper retry.
        var stepsDeferred = new List<string>();
        var storeDeferred = new InMemoryTemporaryEndpointStore(stepsDeferred)
        {
            ProvisioningException = new InvalidOperationException("DDL partial"),
            DropSucceeds = false,
        };
        TemporaryEndpointManager managerDeferred = CreateManager(store: storeDeferred);

        InvalidOperationException ex2 = await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            managerDeferred.RegisterAsync(TempSlug, "inst-1", "app", 60, true, enableDeadLetterQueue: true, null));
        Assert.AreEqual("DDL partial", ex2.Message);
        CollectionAssert.AreEqual(new[] { $"try_drop:{TempSlug}", $"mark_draining:{TempSlug}" }, stepsDeferred);
        TemporaryEndpointRecord? drainingRow = await storeDeferred.GetByNameAsync(SchemaName, TempSlug);
        Assert.IsNotNull(drainingRow);
        Assert.IsTrue(drainingRow.IsDraining);

        // Case 3: TryDropObjectsAsync throws -> marks row Draining and preserves original DDL exception.
        var stepsThrew = new List<string>();
        var storeThrew = new InMemoryTemporaryEndpointStore(stepsThrew)
        {
            ProvisioningException = new InvalidOperationException("DDL root"),
            DropException = new InvalidOperationException("Drop failed"),
        };
        TemporaryEndpointManager managerThrew = CreateManager(store: storeThrew);

        InvalidOperationException ex3 = await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            managerThrew.RegisterAsync(TempSlug, "inst-1", "app", 60, true, enableDeadLetterQueue: true, null));
        Assert.AreEqual("DDL root", ex3.Message);
        CollectionAssert.AreEqual(new[] { $"try_drop:{TempSlug}", $"mark_draining:{TempSlug}" }, stepsThrew);
        TemporaryEndpointRecord? drainingAfterThrow = await storeThrew.GetByNameAsync(SchemaName, TempSlug);
        Assert.IsNotNull(drainingAfterThrow);
        Assert.IsTrue(drainingAfterThrow.IsDraining);
    }

    [TestMethod]
    public async Task RegisterAndUnregisterAsync_BlankClientInstanceId_ThrowsConfigurationExceptionMappedToInvalidArgument()
    {
        TemporaryEndpointManager manager = CreateManager();

        foreach (string blankId in new[] { "", "   " })
        {
            ServiceBrokerConfigurationException regEx = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
                manager.RegisterAsync(TempSlug, blankId, "app", 60, true, false, null));
            RpcException? regRpc = BrokerGrpcService.MapToRpcException(regEx);
            Assert.IsNotNull(regRpc);
            Assert.AreEqual(StatusCode.InvalidArgument, regRpc.StatusCode);

            ServiceBrokerConfigurationException unregEx = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
                manager.UnregisterAsync(TempSlug, blankId, null));
            RpcException? unregRpc = BrokerGrpcService.MapToRpcException(unregEx);
            Assert.IsNotNull(unregRpc);
            Assert.AreEqual(StatusCode.InvalidArgument, unregRpc.StatusCode);
        }
    }

    [TestMethod]
    public void TemporaryLeaseRenewalIntervals_SupportSubSecondHeadroomForOneSecondTtl()
    {
        Assert.AreEqual(TimeSpan.FromMilliseconds(500), EndpointReceiveCoordinator.ComputeLeaseRenewalInterval(TimeSpan.FromSeconds(1)));
        Assert.AreEqual(TimeSpan.FromMilliseconds(250), EndpointReceiveCoordinator.ComputeLeaseRenewalInterval(TimeSpan.FromMilliseconds(400)));
        Assert.AreEqual(TimeSpan.FromSeconds(5), EndpointReceiveCoordinator.ComputeLeaseRenewalInterval(TimeSpan.FromSeconds(10)));
        Assert.AreEqual(TimeSpan.FromSeconds(30), EndpointReceiveCoordinator.ComputeLeaseRenewalInterval(TimeSpan.FromSeconds(120)));

        TimeSpan oneSecHeartbeat = EndpointReceiveCoordinator.ComputeHeartbeatRenewalInterval(TimeSpan.FromSeconds(1));
        Assert.IsLessThan(TimeSpan.FromSeconds(1), oneSecHeartbeat);
        Assert.IsGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(250), oneSecHeartbeat);
        Assert.AreEqual(TimeSpan.FromMilliseconds(250), EndpointReceiveCoordinator.ComputeHeartbeatRenewalInterval(TimeSpan.FromMilliseconds(500)));
        Assert.AreEqual(TimeSpan.FromSeconds(10), EndpointReceiveCoordinator.ComputeHeartbeatRenewalInterval(TimeSpan.FromSeconds(30)));
    }

    [TestMethod]
    public async Task QuarantinePoisonMessageAsync_TemporaryEndpointWithoutDlq_LogsDiscardedWithoutNativeDlqWording()
    {
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var model = TopologyModel.Build(new TopologyOptions());
        var router = new DeadLetterRouter(new RecordingDialogPool());
        var serializer = new SystemTextJsonMessageSerializer();
        var settlementOptions = Options.Create(new SqlServerTransportOptions { ConnectionString = "Server=localhost;Database=sb;" });
        var processor = new MessageSettlementProcessor(
            new StaticTopologyStateProvider(model),
            new NoOpTransport(),
            new RecordingDispatcher(),
            new NoOpScheduledMessageService(),
            settlementOptions,
            serializer,
            router,
            new DelayedRetryScheduler(new NoOpDelayedRetryStore(), new NoOpTransport(), serializer),
            new PoisonMessageGuard(),
            new ReceivePipelineState(settlementOptions),
            new AllowAllAuthorizer(),
            loggerFactory.CreateLogger<MessageSettlementProcessor>());

        var received = new ReceivedBrokerMessage(
            Guid.CreateVersion7(),
            Guid.CreateVersion7(),
            1,
            model.EnvelopeMessageTypeUri,
            "{}"u8.ToArray(),
            $"{ServicePrefix}/services/{TempSlug}",
            model.MessagingContractUri,
            1);

        EndpointTopologyModel noDlq = TopologyModel.BuildTemporaryEndpointModel(ServicePrefix, TempSlug, enableDeadLetterQueue: false);
        await processor.QuarantinePoisonMessageAsync(noDlq, new NoOpTransactionContext(), received, null, 3, "poison", 0, CancellationToken.None);

        EndpointTopologyModel withDlq = TopologyModel.BuildTemporaryEndpointModel(ServicePrefix, TempSlug, enableDeadLetterQueue: true);
        await processor.QuarantinePoisonMessageAsync(withDlq, new NoOpTransactionContext(), received, null, 3, "poison", 0, CancellationToken.None);

        var poisonLogs = loggerProvider.Entries
            .Where(static e => e.EventId.Id == ServiceBrokerLogEventIds.PoisonMessageQuarantined)
            .Select(static e => e.Message)
            .ToList();

        Assert.HasCount(2, poisonLogs);
        Assert.IsFalse(poisonLogs[0].Contains("to native DLQ", StringComparison.OrdinalIgnoreCase));
        StringAssert.Contains(poisonLogs[0], "DLQ disabled", StringComparison.Ordinal);
        StringAssert.Contains(poisonLogs[1], "to native DLQ", StringComparison.Ordinal);
    }

    [TestMethod]
    public void ServiceCollection_RegistersTemporaryEndpointServicesAsSingleton()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerService(opts => opts.ConnectionString = "Server=localhost;Database=sb;");

        ServiceDescriptor? storeDesc = services.FirstOrDefault(static d => d.ServiceType == typeof(ITemporaryEndpointStore));
        ServiceDescriptor? mgrDesc = services.FirstOrDefault(static d => d.ServiceType == typeof(ITemporaryEndpointManager));
        ServiceDescriptor? reaperDesc = services.FirstOrDefault(static d => d.ServiceType == typeof(TemporaryEndpointReaperWorker));

        Assert.IsNotNull(storeDesc);
        Assert.AreEqual(ServiceLifetime.Singleton, storeDesc.Lifetime);
        Assert.IsNotNull(mgrDesc);
        Assert.AreEqual(ServiceLifetime.Singleton, mgrDesc.Lifetime);
        Assert.IsNotNull(reaperDesc);
        Assert.AreEqual(ServiceLifetime.Singleton, reaperDesc.Lifetime);
    }

    [TestMethod]
    public async Task TemporaryEndpointReaperWorker_PoolTimeoutInvalidOperationException_KeepsHostRunningAndRecoversOnNextTick()
    {
        int reapCalls = 0;
        var recoveredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stubManager = new FaultingTemporaryEndpointManager(
            onReap: () =>
            {
                int call = Interlocked.Increment(ref reapCalls);
                if (call == 1)
                {
                    throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
                }

                recoveredTcs.TrySetResult();
                return 0;
            });

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton<ITemporaryEndpointManager>(stubManager);
        builder.Services.AddSingleton(Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb;Integrated Security=true;TrustServerCertificate=true;",
            TemporaryEndpointReaperInterval = TimeSpan.FromSeconds(1),
        }));
        builder.Services.AddHostedService(sp => new TemporaryEndpointReaperWorker(
            sp.GetRequiredService<ITemporaryEndpointManager>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>(),
            sp.GetRequiredService<ILogger<TemporaryEndpointReaperWorker>>()));

        using IHost host = builder.Build();
        IHostApplicationLifetime lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        await host.StartAsync();
        try
        {
            await recoveredTcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.IsFalse(lifetime.ApplicationStopping.IsCancellationRequested, "Host must remain running after pool-timeout InvalidOperationException in TemporaryEndpointReaperWorker.");
            Assert.IsGreaterThanOrEqualTo(2, Volatile.Read(ref reapCalls));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [TestMethod]
    public async Task EndpointReceiveCoordinator_TemporaryLeaseRenewal_PoolTimeoutInvalidOperationException_KeepsLoopAndHeartbeatAlive()
    {
        int renewCalls = 0;
        var thirdRenewSucceeded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tempEndpoint = TopologyModel.BuildTemporaryEndpointModel(ServicePrefix, TempSlug, enableDeadLetterQueue: false);
        var model = TopologyModel.Build(new TopologyOptions());
        var stubManager = new FaultingTemporaryEndpointManager(
            activeEndpoint: (tempEndpoint, TimeSpan.FromSeconds(1)),
            onRenew: () =>
            {
                int call = Interlocked.Increment(ref renewCalls);
                if (call <= 2)
                {
                    throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
                }

                thirdRenewSucceeded.TrySetResult();
                return true;
            });

        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb;Integrated Security=true;TrustServerCertificate=true;",
            DeliveryLeaseTimeout = TimeSpan.FromSeconds(5),
        });
        var transport = new IdleReceivingTransport();
        var txFactory = new NoOpTransactionFactory();
        var serializer = new SystemTextJsonMessageSerializer();
        var sysHandler = new ServiceBrokerSystemMessageHandler(transport);
        using var pipelineState = new ReceivePipelineState(options);
        var dialogPool = new RecordingDialogPool();
        var authorizer = new BrokerAuthorizer(new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions())), NullLogger<BrokerAuthorizer>.Instance);
        var settlement = new MessageSettlementProcessor(
            new StaticTopologyStateProvider(model),
            transport,
            new NoOpMessageDispatcher(),
            new NoOpScheduledMessageService(),
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(new NoOpDelayedRetryStore(), transport, serializer),
            new PoisonMessageGuard(),
            pipelineState,
            authorizer,
            NullLogger<MessageSettlementProcessor>.Instance);
        var worker = new EndpointReceiveWorker(
            new StaticTopologyStateProvider(model),
            txFactory,
            transport,
            options,
            serializer,
            sysHandler,
            new PoisonMessageGuard(),
            settlement,
            pipelineState,
            NullLogger<EndpointReceiveWorker>.Instance);
        var coordinator = new EndpointReceiveCoordinator(
            new StaticTopologyStateProvider(model),
            pipelineState,
            worker,
            options,
            new StubHostApplicationLifetime(),
            NullLogger<EndpointReceiveCoordinator>.Instance,
            temporaryEndpointManager: stubManager);

        using var session = new ChannelConsumeDeliverySession(new ConsumeSessionInit(
            EndpointName: TempSlug,
            ClientInstanceId: "client-temp-1",
            ApplicationName: "ut-app",
            InitialCredits: 4,
            ReceiveBatchSize: 1,
            IsTemporary: true));

        using var streamCts = new CancellationTokenSource();
        Task streamTask = coordinator.RunStreamSessionAsync(session, streamCts.Token);

        // Give stream a moment to enter ReadClientEventsLoopAsync and RunTemporaryLeaseRenewalLoopAsync.
        await Task.Delay(TimeSpan.FromMilliseconds(150));

        // Send a Heartbeat event; call #2 throws pool timeout InvalidOperationException.
        session.EnqueueEvent(new ConsumeClientEvent(ConsumeClientEventKind.Heartbeat, AdditionalCredits: 0, DeliveryId: "delivery-1"));

        // Wait for timer renewal tick #3 to succeed while stream stays alive.
        await thirdRenewSucceeded.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsFalse(streamTask.IsCompleted, "Stream must stay alive after pool-timeout InvalidOperationException during lease renewal.");
        Assert.IsGreaterThanOrEqualTo(3, Volatile.Read(ref renewCalls));

        session.EnqueueEvent(new ConsumeClientEvent(ConsumeClientEventKind.Drain));
        await streamTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    private sealed class FaultingTemporaryEndpointManager(
        (EndpointTopologyModel Endpoint, TimeSpan OrphanTtl)? activeEndpoint = null,
        Func<int>? onReap = null,
        Func<bool>? onRenew = null) : ITemporaryEndpointManager
    {
        public Task<EndpointTopologyModel> RegisterAsync(string endpointName, string clientInstanceId, string applicationName, int orphanTtlSeconds, bool enableNativePoisonHandling, bool enableDeadLetterQueue, BrokerPrincipal? principal, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<(bool Unregistered, bool DeferredDrop)> UnregisterAsync(string endpointName, string clientInstanceId, BrokerPrincipal? principal, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<(EndpointTopologyModel Endpoint, TimeSpan OrphanTtl)?> TryResolveActiveEndpointAsync(string endpointName, string clientInstanceId, BrokerPrincipal? principal, CancellationToken cancellationToken = default) =>
            Task.FromResult(activeEndpoint);

        public Task<bool> RenewLeaseAsync(string endpointName, string clientInstanceId, BrokerPrincipal? principal, TimeSpan orphanTtl, CancellationToken cancellationToken = default) =>
            Task.FromResult(onRenew?.Invoke() ?? true);

        public Task<int> ReapExpiredAndDrainingAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(onReap?.Invoke() ?? 0);
    }

    private sealed class StubHostApplicationLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication()
        {
        }
    }

    private sealed class ChannelConsumeDeliverySession(ConsumeSessionInit init) : IConsumeDeliverySession
    {
        private readonly Channel<ConsumeClientEvent> _events = Channel.CreateUnbounded<ConsumeClientEvent>();

        public ConsumeSessionInit Init { get; } = init;

        public void EnqueueEvent(ConsumeClientEvent clientEvent) => _events.Writer.TryWrite(clientEvent);

        public async IAsyncEnumerable<ConsumeClientEvent> ReadClientEventsAsync([EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ConsumeClientEvent item in _events.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return item;
            }
        }

        public Task SendDeliveryAsync(DeliveredBrokerMessage delivery, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendLeaseExtendedAsync(string deliveryId, DateTimeOffset newLeaseExpiresAt, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task TrySendDrainingAsync(string reason, CancellationToken cancellationToken) => Task.CompletedTask;
        public void Dispose() => _events.Writer.TryComplete();
    }

    private sealed class IdleReceivingTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public async Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default)
        {
            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
            return [];
        }
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class NoOpTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerConnectionSession>(new NoOpConnectionSession());
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new NoOpTransactionContext());
        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new NoOpTransactionContext());
        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            action(new NoOpTransactionContext(), cancellationToken);
        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            action(new NoOpTransactionContext(), cancellationToken);
    }

    private sealed class NoOpConnectionSession : IBrokerConnectionSession
    {
        public bool IsOpen => true;
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new NoOpTransactionContext());
        public void ClearPoolOnTransientError(Exception exception)
        {
        }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class NoOpMessageDispatcher : IBrokerMessageDispatcher
    {
        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
    }

    private static SqlServerTransportOptions CreateValidOptions() => new()
    {
        ConnectionString = "Server=localhost;Database=sb;Integrated Security=true;TrustServerCertificate=true;",
    };

    private static TemporaryEndpointManager CreateManager(
        Action<SqlServerTransportOptions>? configure = null,
        TopologyModel? model = null,
        InMemoryTemporaryEndpointStore? store = null,
        RecordingSubscriptionRegistry? subscriptionRegistry = null,
        RecordingDialogPool? dialogPool = null,
        ILogger<TemporaryEndpointManager>? logger = null,
        TimeProvider? timeProvider = null)
    {
        SqlServerTransportOptions opts = CreateValidOptions();
        configure?.Invoke(opts);
        return new TemporaryEndpointManager(
            new StaticTopologyStateProvider(model ?? TopologyModel.Build(new TopologyOptions())),
            store ?? new InMemoryTemporaryEndpointStore(),
            subscriptionRegistry ?? new RecordingSubscriptionRegistry(),
            dialogPool ?? new RecordingDialogPool(),
            Options.Create(opts),
            logger: logger,
            timeProvider: timeProvider);
    }

    private sealed class InMemoryTemporaryEndpointStore(List<string>? steps = null) : ITemporaryEndpointStore
    {
        private readonly ConcurrentDictionary<string, TemporaryEndpointRecord> _rows = new(StringComparer.OrdinalIgnoreCase);

        public bool DropSucceeds { get; set; } = true;

        public Exception? ProvisioningException { get; set; }

        public Exception? DropException { get; set; }

        public Task<TemporaryEndpointRegistrationResult> RegisterOrRenewAsync(
            string schemaName,
            TemporaryEndpointRecord record,
            int maxTemporaryEndpoints,
            CancellationToken cancellationToken = default)
        {
            if (_rows.TryGetValue(record.EndpointName, out TemporaryEndpointRecord? existing))
            {
                if (existing.IsDraining)
                {
                    return Task.FromResult(new TemporaryEndpointRegistrationResult(
                        TemporaryEndpointRegistrationOutcome.DrainingConflict,
                        existing,
                        "draining"));
                }

                if (!string.Equals(existing.OwnerPrincipalId, record.OwnerPrincipalId, StringComparison.Ordinal)
                    || !string.Equals(existing.OwnerInstanceId, record.OwnerInstanceId, StringComparison.Ordinal))
                {
                    return Task.FromResult(new TemporaryEndpointRegistrationResult(
                        TemporaryEndpointRegistrationOutcome.OwnershipConflict,
                        existing,
                        "ownership mismatch"));
                }

                TemporaryEndpointRecord renewed = existing with
                {
                    ApplicationName = record.ApplicationName,
                    OrphanTtlSeconds = record.OrphanTtlSeconds,
                    LastHeartbeatUtc = record.LastHeartbeatUtc,
                    ExpiresAtUtc = record.ExpiresAtUtc,
                };
                _rows[record.EndpointName] = renewed;
                return Task.FromResult(new TemporaryEndpointRegistrationResult(
                    TemporaryEndpointRegistrationOutcome.Renewed,
                    renewed));
            }

            if (_rows.Count >= maxTemporaryEndpoints)
            {
                return Task.FromResult(new TemporaryEndpointRegistrationResult(
                    TemporaryEndpointRegistrationOutcome.LimitExceeded,
                    ConflictDetail: "cap reached"));
            }

            _rows[record.EndpointName] = record;
            return Task.FromResult(new TemporaryEndpointRegistrationResult(
                TemporaryEndpointRegistrationOutcome.Created,
                record));
        }

        public Task<bool> TryRenewLeaseAsync(
            string schemaName,
            string endpointName,
            string ownerInstanceId,
            string? ownerPrincipalId,
            DateTimeOffset lastHeartbeatUtc,
            DateTimeOffset expiresAtUtc,
            CancellationToken cancellationToken = default)
        {
            if (_rows.TryGetValue(endpointName, out TemporaryEndpointRecord? existing)
                && !existing.IsDraining
                && string.Equals(existing.OwnerInstanceId, ownerInstanceId, StringComparison.Ordinal)
                && string.Equals(existing.OwnerPrincipalId, ownerPrincipalId, StringComparison.Ordinal))
            {
                _rows[endpointName] = existing with { LastHeartbeatUtc = lastHeartbeatUtc, ExpiresAtUtc = expiresAtUtc };
                return Task.FromResult(true);
            }

            return Task.FromResult(false);
        }

        public Task<bool> MarkDrainingAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default)
        {
            steps?.Add($"mark_draining:{endpointName}");
            if (_rows.TryGetValue(endpointName, out TemporaryEndpointRecord? existing))
            {
                _rows[endpointName] = existing with { State = (byte)TemporaryEndpointState.Draining };
                return Task.FromResult(true);
            }

            return Task.FromResult(false);
        }

        public Task<bool> DeleteAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default)
        {
            steps?.Add($"delete_row:{endpointName}");
            return Task.FromResult(_rows.TryRemove(endpointName, out _));
        }

        public Task<TemporaryEndpointRecord?> GetByNameAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(_rows.TryGetValue(endpointName, out TemporaryEndpointRecord? rec) ? rec : null);

        public Task<IReadOnlyList<TemporaryEndpointRecord>> ListAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TemporaryEndpointRecord>>([.. _rows.Values.OrderBy(static r => r.EndpointName, StringComparer.Ordinal)]);

        public Task<IReadOnlyList<TemporaryEndpointRecord>> ListExpiredOrDrainingAsync(string schemaName, DateTimeOffset nowUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TemporaryEndpointRecord>>(
                [.. _rows.Values.Where(r => r.IsDraining || r.ExpiresAtUtc <= nowUtc)]);

        public ConcurrentDictionary<string, bool> QueuePoisonStates { get; } = new(StringComparer.OrdinalIgnoreCase);

        public bool DeferNextPoisonReconcile { get; set; }

        public List<(string QueueName, bool ExpectedEnabled)> PoisonReconcileCalls { get; } = [];

        public Task ExecuteProvisioningStatementsAsync(ITopologyModel model, EndpointTopologyModel endpoint, CancellationToken cancellationToken = default)
        {
            if (ProvisioningException is not null)
            {
                return Task.FromException(ProvisioningException);
            }

            QueuePoisonStates[endpoint.QueueName] = endpoint.EnableNativePoisonMessageHandling;
            if (endpoint.HasDeadLetterQueue)
            {
                QueuePoisonStates[endpoint.DeadLetterQueueName] = true;
            }

            return Task.CompletedTask;
        }

        public Task<bool?> TryGetQueuePoisonHandlingAsync(string schemaName, string queueName, CancellationToken cancellationToken = default) =>
            Task.FromResult(QueuePoisonStates.TryGetValue(queueName, out bool enabled) ? (bool?)enabled : null);

        public Task<bool> TryReconcileQueuePoisonHandlingAsync(string schemaName, string queueName, bool expectedEnabled, Action<bool>? onDeferredAltered = null, CancellationToken cancellationToken = default)
        {
            PoisonReconcileCalls.Add((queueName, expectedEnabled));
            bool current = QueuePoisonStates.TryGetValue(queueName, out bool existing) ? existing : expectedEnabled;
            if (DeferNextPoisonReconcile)
            {
                DeferNextPoisonReconcile = false;
                return Task.FromResult(current);
            }

            QueuePoisonStates[queueName] = expectedEnabled;
            return Task.FromResult(expectedEnabled);
        }

        public Task DrainAndEndConversationsAsync(string schemaName, TemporaryEndpointRecord record, CancellationToken cancellationToken = default)
        {
            steps?.Add($"drain_end:{record.EndpointName}");
            return Task.CompletedTask;
        }

        public Task<bool> TryDropObjectsAsync(string schemaName, TemporaryEndpointRecord record, CancellationToken cancellationToken = default)
        {
            steps?.Add($"try_drop:{record.EndpointName}");
            return DropException is not null
                ? Task.FromException<bool>(DropException)
                : Task.FromResult(DropSucceeds);
        }
    }

    private sealed class RecordingSubscriptionRegistry(List<string>? steps = null) : ISubscriptionRegistry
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

        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default)
        {
            steps?.Add($"delete_subs:{subscriberService}");
            return Task.FromResult(1);
        }
    }

    private sealed class RecordingDialogPool(List<string>? steps = null) : IDialogPool
    {
        public List<string> SentTargets { get; } = [];
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;

        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            SentTargets.Add(targetServiceUri);
            return Task.CompletedTask;
        }

        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default)
        {
            steps?.Add($"retire_dialog:{targetServiceUri}");
            return Task.FromResult(1);
        }

        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);

        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);

        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class StaticTopologyStateProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "tmp-ut-node";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class RecordingDispatcher : IBrokerMessageDispatcher
    {
        public int PublishedCount { get; private set; }
        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default)
        {
            PublishedCount++;
            return Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        }
    }

    private sealed class NoOpScheduledMessageService : IScheduledMessageService
    {
        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class NoOpDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.FromResult<DelayedRetryEntry?>(null);
    }

    private sealed class NoOpTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) => Task.FromResult(Guid.CreateVersion7());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class NoOpTransactionContext : IBrokerTransactionContext
    {
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class AllowAllAuthorizer : IBrokerAuthorizer
    {
        public void Authorize(BrokerPrincipal principal, BrokerAclOperation operation, string? target)
        {
        }

        public void AuthorizeAllMessageTypes(BrokerPrincipal principal, BrokerAclOperation operation, IReadOnlyList<string> messageTypes)
        {
        }

        public void AuthorizeFaultPublish(BrokerPrincipal principal, string endpointName, IReadOnlyList<string> faultMessageTypes)
        {
        }

        public bool HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation) => true;
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new RecordingLogger(this);

        public void Dispose()
        {
        }

        private sealed class RecordingLogger(RecordingLoggerProvider provider) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                provider.Entries.Enqueue((logLevel, eventId, formatter(state, exception)));
        }
    }
}
