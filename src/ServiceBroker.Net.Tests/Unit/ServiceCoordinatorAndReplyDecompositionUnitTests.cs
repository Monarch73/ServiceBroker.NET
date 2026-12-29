using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests verifying Batch 3 Wave 1: <see cref="ReceivePipelineState"/> state &amp; idempotent disposal,
/// elimination of <c>IReceiveCoordinatorCallbacks</c>, narrow interface boundaries
/// (<see cref="IReceiveEndpointDiagnostics"/> / <see cref="IEndpointReceiveCoordinator"/>), and DI wiring.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceCoordinatorAndReplyDecompositionUnitTests
{
    private const string ValidConnectionString = "Server=localhost;Database=sb_wave1_ut;Integrated Security=true;TrustServerCertificate=true;";
    private static readonly string[] ExpectedOrdersDisabled = ["orders"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void ReceivePipelineState_CountersAndThresholds_TrackMutationsCorrectly()
    {
        IOptions<SqlServerTransportOptions> options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            DefaultPoisonRollbackThreshold = 3,
            MaxTotalSqlReceiveWorkers = 4,
        });

        using var state = new ReceivePipelineState(options);

        Assert.AreEqual(0L, state.ActiveStreamCount);
        Assert.AreEqual(0L, state.ActiveSqlWorkerCount);
        Assert.AreEqual(0L, state.LeaseExtensionCount);
        Assert.AreEqual(0L, state.LeaseExpirationCount);
        Assert.AreEqual(0L, state.QuarantinedPoisonCount);
        Assert.AreEqual(0L, state.QueueDisabledDetectionCount);
        Assert.AreEqual(0L, state.TotalSqlReceiveRoundTrips);
        Assert.AreEqual(0L, state.GetReceiveBatchCount("orders"));
        Assert.AreEqual(3, state.GetPoisonRollbackThreshold("orders"));

        state.IncrementSqlReceiveRoundTrip();
        state.IncrementSqlReceiveRoundTrip();
        state.IncrementReceiveBatchCount("orders");
        state.IncrementLeaseExtension();
        state.IncrementLeaseExpiration();
        state.IncrementQuarantinedPoison();
        state.IncrementActiveSqlWorker("orders");
        Assert.AreEqual(1L, state.ActiveSqlWorkerCount);
        state.DecrementActiveSqlWorker("orders");
        Assert.AreEqual(0L, state.ActiveSqlWorkerCount);

        Assert.AreEqual(2L, state.TotalSqlReceiveRoundTrips);
        Assert.AreEqual(1L, state.GetReceiveBatchCount("orders"));
        Assert.AreEqual(1L, state.LeaseExtensionCount);
        Assert.AreEqual(1L, state.LeaseExpirationCount);
        Assert.AreEqual(1L, state.QuarantinedPoisonCount);

        state.SetPoisonRollbackThreshold("orders", 10);
        Assert.AreEqual(PoisonMessageGuard.MaxRollbackThreshold, state.GetPoisonRollbackThreshold("orders"));
        state.SetPoisonRollbackThreshold("billing", 2);
        Assert.AreEqual(2, state.GetPoisonRollbackThreshold("billing"));
        state.SetPoisonRollbackThreshold("ignored", 0);
        Assert.AreEqual(3, state.GetPoisonRollbackThreshold("ignored"));
    }

    [TestMethod]
    public void ReceivePipelineState_QueueDisabledAndConnectedStreams_MaintainAccurateSnapshots()
    {
        using var state = new ReceivePipelineState(Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
        }));

        DateTimeOffset t1 = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
        DateTimeOffset t2 = t1.AddSeconds(5);

        Assert.IsFalse(state.IsQueueDisabled("orders"));
        Assert.AreEqual(0, state.GetDisabledEndpoints().Count);

        state.MarkQueueDisabled("orders", t1);
        Assert.IsTrue(state.IsQueueDisabled("orders"));
        Assert.AreEqual(1L, state.QueueDisabledDetectionCount);
        CollectionAssert.AreEquivalent(ExpectedOrdersDisabled, state.GetDisabledEndpoints().ToArray());

        state.ClearQueueDisabledState("orders");
        Assert.IsFalse(state.IsQueueDisabled("orders"));
        Assert.AreEqual(0, state.GetDisabledEndpoints().Count);
        Assert.AreEqual(1L, state.QueueDisabledDetectionCount);

        var streamB = new ConnectedClientStreamDto("s-2", "c-2", "app", "zeta", 4, 2, t2);
        var streamA = new ConnectedClientStreamDto("s-1", "c-1", "app", "alpha", 4, 2, t1);
        state.RegisterConnectedStream(streamB);
        state.RegisterConnectedStream(streamA);

        Assert.AreEqual(2L, state.ActiveStreamCount);
        IReadOnlyList<ConnectedClientStreamDto> clients = state.GetConnectedClients();
        Assert.AreEqual(2, clients.Count);
        Assert.AreEqual("alpha", clients[0].EndpointName);
        Assert.AreEqual("zeta", clients[1].EndpointName);

        state.UnregisterConnectedStream("s-1");
        state.UnregisterConnectedStream("s-missing");
        Assert.AreEqual(1L, state.ActiveStreamCount);
        Assert.AreEqual("s-2", state.GetConnectedClients()[0].StreamId);

        state.UnregisterConnectedStream("s-2");
        Assert.AreEqual(0L, state.ActiveStreamCount);
        Assert.AreEqual(0, state.GetConnectedClients().Count);
    }

    [TestMethod]
    public async Task ReceivePipelineState_WorkerSlotsAndDispose_AreBoundedAndIdempotent()
    {
        var state = new ReceivePipelineState(Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            MaxTotalSqlReceiveWorkers = 1,
        }));

        await state.WaitForGlobalWorkerSlotAsync(TestContext.CancellationToken);
        using var waitCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(() => state.WaitForGlobalWorkerSlotAsync(waitCts.Token));
        state.ReleaseGlobalWorkerSlot();

        state.Dispose();
        state.Dispose();
    }

    [TestMethod]
    public void ReceivePipeline_BoundariesAndReflectionChecks_EnforceAcyclicNarrowInterfaces()
    {
        Assembly serviceAssembly = typeof(ServiceBrokerServiceExtensions).Assembly;

        Type? callbackInterface = serviceAssembly.GetType("ServiceBroker.Net.Service.Broker.IReceiveCoordinatorCallbacks");
        Assert.IsNull(callbackInterface, "IReceiveCoordinatorCallbacks cycle interface must be deleted.");

        Type diagnosticsType = typeof(IReceiveEndpointDiagnostics);
        Assert.IsTrue(diagnosticsType.IsInterface);
        Assert.IsTrue(diagnosticsType.IsPublic);

        string[] diagnosticMethods = diagnosticsType
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Select(static m => m.Name)
            .ToArray();
        string[] prohibitedPrefixes = ["Set", "Increment", "Decrement", "Mark", "Clear", "Register", "Unregister", "Wait", "Release", "Run"];
        foreach (string methodName in diagnosticMethods)
        {
            Assert.IsFalse(
                prohibitedPrefixes.Any(p => methodName.StartsWith(p, StringComparison.Ordinal)),
                $"IReceiveEndpointDiagnostics must expose zero mutation methods (found '{methodName}').");
        }

        Assert.IsFalse(typeof(EndpointReceiveCoordinator).IsPublic, "EndpointReceiveCoordinator must be internal.");
        Assert.IsFalse(typeof(IDisposable).IsAssignableFrom(typeof(EndpointReceiveCoordinator)), "EndpointReceiveCoordinator must not own disposable resources.");
        Assert.AreEqual(8, typeof(EndpointReceiveCoordinator).GetConstructors().Single().GetParameters().Length);

        ParameterInfo[] grpcParams = typeof(BrokerGrpcService).GetConstructors().Single().GetParameters();
        Assert.IsTrue(grpcParams.Any(static p => p.ParameterType == typeof(IEndpointReceiveCoordinator)));
        Assert.IsFalse(grpcParams.Any(static p => p.ParameterType == typeof(EndpointReceiveCoordinator)));

        ParameterInfo[] healthParams = typeof(ServiceBrokerHealthCheck).GetConstructors().Single().GetParameters();
        Assert.IsTrue(healthParams.Any(static p => p.ParameterType == typeof(IReceiveEndpointDiagnostics)));
        Assert.IsFalse(healthParams.Any(static p => p.ParameterType == typeof(EndpointReceiveCoordinator)));

        ParameterInfo[] diagParams = typeof(PipelineDiagnosticsService).GetConstructors().Single().GetParameters();
        Assert.IsTrue(diagParams.Any(static p => p.ParameterType == typeof(IReceiveEndpointDiagnostics)));
        Assert.IsFalse(diagParams.Any(static p => p.ParameterType == typeof(EndpointReceiveCoordinator)));
    }

    [TestMethod]
    public async Task AddServiceBrokerService_ResolvesReceiveInterfacesToExpectedSingletons()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IHostApplicationLifetime, StubHostLifetime>();
        services.AddServiceBrokerService(transport => transport.ConnectionString = ValidConnectionString);

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        IReceiveEndpointDiagnostics diagnostics = provider.GetRequiredService<IReceiveEndpointDiagnostics>();
        ReceivePipelineState pipelineState = provider.GetRequiredService<ReceivePipelineState>();
        IEndpointReceiveCoordinator receiveCoordinator = provider.GetRequiredService<IEndpointReceiveCoordinator>();
        EndpointReceiveCoordinator concreteCoordinator = provider.GetRequiredService<EndpointReceiveCoordinator>();

        Assert.AreSame(pipelineState, diagnostics);
        Assert.AreSame(concreteCoordinator, receiveCoordinator);
        Assert.IsNotNull(provider.GetRequiredService<MessageSettlementProcessor>());
        Assert.IsNotNull(provider.GetRequiredService<EndpointReceiveWorker>());
    }

    [TestMethod]
    public void EndpointRoutingResolver_ResolvesExactKeySlugFallbackNullAndClampsPoolSize()
    {
        var routeOrders = new EndpointRoutingOptions
        {
            EnableDialogEncryption = true,
            DialogPoolSizeOverride = 999,
        };
        var routeSmall = new EndpointRoutingOptions
        {
            DialogPoolSizeOverride = 0,
        };
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            DialogPoolSize = 8,
            EndpointRoutes =
            {
                ["orders"] = routeOrders,
                ["small"] = routeSmall,
            },
        });

        var resolver = new EndpointRoutingResolver(options);

        Assert.AreSame(routeOrders, resolver.Resolve("orders"));
        Assert.AreSame(routeOrders, resolver.Resolve("//servicebroker.net/services/orders"));
        Assert.IsNull(resolver.Resolve("//servicebroker.net/services/unconfigured"));
        Assert.IsNull(resolver.Resolve(null));
        Assert.IsNull(resolver.Resolve("   "));

        Assert.AreEqual(ServiceBrokerServiceDefaults.MaxDialogPoolSize, resolver.ResolveEffectivePoolSize("orders"));
        Assert.AreEqual(ServiceBrokerServiceDefaults.MaxDialogPoolSize, resolver.ResolveEffectivePoolSize("//servicebroker.net/services/orders"));
        Assert.AreEqual(ServiceBrokerServiceDefaults.MinDialogPoolSize, resolver.ResolveEffectivePoolSize("small"));
        Assert.AreEqual(8, resolver.ResolveEffectivePoolSize("//servicebroker.net/services/unconfigured"));
    }

    [TestMethod]
    public async Task PendingRequestRegistry_LifecycleCompletionsErrorsAndCancelAll_BehaveDeterministically()
    {
        var registry = new PendingRequestRegistry();

        // 1. Reply completion
        Guid replyHandle = Guid.NewGuid();
        Guid replyReqId = Guid.CreateVersion7();
        Task<BrokerRequestResult> replyTask = registry.Register(replyHandle, replyReqId, TimeSpan.FromSeconds(5));
        Assert.AreEqual(1, registry.PendingCount);

        var expectedResult = new BrokerRequestResult(IsFault: false, new byte[] { 1, 2, 3 });
        registry.CompleteReply(replyHandle, expectedResult);
        Assert.AreSame(expectedResult, await replyTask);
        Assert.AreEqual(0, registry.PendingCount);

        // 2. Abandoned dialog -> RequestFaultException
        Guid abandonedHandle = Guid.NewGuid();
        Guid abandonedReqId = Guid.CreateVersion7();
        Task<BrokerRequestResult> abandonedTask = registry.Register(abandonedHandle, abandonedReqId, TimeSpan.FromSeconds(5));
        registry.CompleteAbandoned(abandonedHandle);
        RequestFaultException abandonedEx = await Assert.ThrowsExactlyAsync<RequestFaultException>(() => abandonedTask);
        Assert.AreEqual(abandonedReqId, abandonedEx.RequestMessageId);

        // 3. DialogLifetimeExpired -> RequestTimeoutException
        Guid expiredHandle = Guid.NewGuid();
        Guid expiredReqId = Guid.CreateVersion7();
        Task<BrokerRequestResult> expiredTask = registry.Register(expiredHandle, expiredReqId, TimeSpan.FromSeconds(12));
        registry.CompleteDialogError(expiredHandle, new ServiceBrokerErrorInfo(SqlErrorNumbers.DialogLifetimeExpired, "Lifetime expired"));
        RequestTimeoutException timeoutEx = await Assert.ThrowsExactlyAsync<RequestTimeoutException>(() => expiredTask);
        Assert.AreEqual(expiredReqId, timeoutEx.RequestMessageId);
        Assert.AreEqual(TimeSpan.FromSeconds(12), timeoutEx.Timeout);

        // 4. Non-expiry dialog error -> RequestFaultException
        Guid errorHandle = Guid.NewGuid();
        Guid errorReqId = Guid.CreateVersion7();
        Task<BrokerRequestResult> errorTask = registry.Register(errorHandle, errorReqId, TimeSpan.FromSeconds(5));
        registry.CompleteDialogError(errorHandle, new ServiceBrokerErrorInfo(8429, "Target service unavailable"));
        RequestFaultException dialogFaultEx = await Assert.ThrowsExactlyAsync<RequestFaultException>(() => errorTask);
        Assert.AreEqual(errorReqId, dialogFaultEx.RequestMessageId);
        Assert.AreEqual("8429", dialogFaultEx.ErrorCode);

        // 5. CancelAll cancels active waiters and fails subsequent Register immediately
        Guid cancelHandle = Guid.NewGuid();
        Task<BrokerRequestResult> cancelTask = registry.Register(cancelHandle, Guid.CreateVersion7(), TimeSpan.FromSeconds(5));
        registry.CancelAll();
        Assert.AreEqual(0, registry.PendingCount);
        await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => cancelTask);

        Assert.ThrowsExactly<OperationCanceledException>(
            () => registry.Register(Guid.NewGuid(), Guid.CreateVersion7(), TimeSpan.FromSeconds(5)));
    }

    [TestMethod]
    public async Task ReplyReceiveWorker_ProcessReplyBatchAsync_PreservesPostCommitOrderingFaultDetectionAndSameBatchDedup()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var transport = new RecordingStubTransport();
        var txFactory = new RecordingStubTransactionFactory();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        var pendingRequests = new PendingRequestRegistry();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
        });

        var worker = new ReplyReceiveWorker(
            txFactory,
            transport,
            options,
            serializer,
            systemHandler,
            pendingRequests,
            NullLogger<ReplyReceiveWorker>.Instance);

        Guid replyAndEndHandle = Guid.NewGuid();
        Guid faultByTypeHandle = Guid.NewGuid();
        Guid faultByHeaderHandle = Guid.NewGuid();

        Task<BrokerRequestResult> replyTask = pendingRequests.Register(replyAndEndHandle, Guid.CreateVersion7(), TimeSpan.FromSeconds(10));
        Task<BrokerRequestResult> faultByTypeTask = pendingRequests.Register(faultByTypeHandle, Guid.CreateVersion7(), TimeSpan.FromSeconds(10));
        Task<BrokerRequestResult> faultByHeaderTask = pendingRequests.Register(faultByHeaderHandle, Guid.CreateVersion7(), TimeSpan.FromSeconds(10));

        JsonElement emptyPayload = JsonDocument.Parse("{}").RootElement.Clone();

        byte[] okBytes = serializer.SerializeEnvelope(new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:ok:v1",
            MessageTypes = ["urn:message:ut:ok:v1"],
            SchemaVersion = 1,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/orders",
            Payload = emptyPayload,
        }).ToArray();

        byte[] faultTypeBytes = serializer.SerializeEnvelope(new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = ReplyEndpointManager.RequestFaultMessageTypeUrn,
            MessageTypes = [ReplyEndpointManager.RequestFaultMessageTypeUrn],
            SchemaVersion = 1,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/orders",
            Payload = emptyPayload,
        }).ToArray();

        byte[] faultHeaderBytes = serializer.SerializeEnvelope(new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:custom-fault:v1",
            MessageTypes = ["urn:message:ut:custom-fault:v1"],
            SchemaVersion = 1,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/orders",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
            },
            Payload = emptyPayload,
        }).ToArray();

        ReceivedBrokerMessage[] batch =
        [
            new ReceivedBrokerMessage(Guid.NewGuid(), replyAndEndHandle, 1, "//servicebroker.net/v1/messages/envelope", okBytes, "//servicebroker.net/reply", "//servicebroker.net/v1/contracts/messaging", 1),
            new ReceivedBrokerMessage(Guid.NewGuid(), replyAndEndHandle, 2, ServiceBrokerSystemMessageTypes.EndDialog, ReadOnlyMemory<byte>.Empty, "//servicebroker.net/reply", "//servicebroker.net/v1/contracts/messaging", 2),
            new ReceivedBrokerMessage(Guid.NewGuid(), faultByTypeHandle, 1, "//servicebroker.net/v1/messages/envelope", faultTypeBytes, "//servicebroker.net/reply", "//servicebroker.net/v1/contracts/messaging", 3),
            new ReceivedBrokerMessage(Guid.NewGuid(), faultByHeaderHandle, 1, "//servicebroker.net/v1/messages/envelope", faultHeaderBytes, "//servicebroker.net/reply", "//servicebroker.net/v1/contracts/messaging", 4),
        ];

        await using var tx = new RecordingStubTransactionContext();
        var postCommitActions = new List<Action>();

        await worker.ProcessReplyBatchAsync(tx, batch, postCommitActions, TestContext.CancellationToken);

        // Strictly post-commit: tasks must NOT complete until postCommitActions run.
        Assert.IsFalse(replyTask.IsCompleted);
        Assert.IsFalse(faultByTypeTask.IsCompleted);
        Assert.IsFalse(faultByHeaderTask.IsCompleted);
        Assert.AreEqual(3, postCommitActions.Count, "Same-batch EndDialog after Reply on the same handle must be deduplicated.");
        Assert.AreEqual(3, transport.EndConversationCalls.Count);

        foreach (Action complete in postCommitActions)
        {
            complete();
        }

        BrokerRequestResult okResult = await replyTask;
        BrokerRequestResult faultTypeResult = await faultByTypeTask;
        BrokerRequestResult faultHeaderResult = await faultByHeaderTask;

        Assert.IsFalse(okResult.IsFault);
        Assert.IsTrue(faultTypeResult.IsFault);
        Assert.IsTrue(faultHeaderResult.IsFault);
    }

    [TestMethod]
    public async Task RequestReplyCoordinator_TimeoutAndCancellation_RemovePendingHandleAndEndDialogAutonomously()
    {
        var fakeTime = new ManualTimeProvider(new DateTimeOffset(2026, 12, 15, 22, 0, 0, TimeSpan.Zero));
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            ProvisioningMode = ProvisioningMode.AutoCreate,
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var serializer = new SystemTextJsonMessageSerializer();
        var transport = new RecordingStubTransport();
        var txFactory = new RecordingStubTransactionFactory();
        var pendingRequests = new PendingRequestRegistry();
        var host = new StubReplyEndpointHost("//servicebroker.net/services/broker/reply/test", "q_reply_test", isDynamic: true);

        var coordinator = new RequestReplyCoordinator(
            host,
            new StubTopologyProvider(model),
            new EmptySubscriptionRegistry(),
            new EndpointRoutingResolver(options),
            txFactory,
            transport,
            options,
            serializer,
            pendingRequests,
            fakeTime);

        byte[] requestBytes = serializer.SerializeEnvelope(new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:req:v1",
            MessageTypes = ["urn:message:ut:req:v1"],
            SchemaVersion = 1,
            SentAt = fakeTime.GetUtcNow(),
            SourceService = model.BusInitiatorServiceUri,
            Payload = JsonDocument.Parse("{}").RootElement.Clone(),
        }).ToArray();

        // 1. Timeout path -> removes pending handle and calls EndConversationAsync via autonomous transaction
        Guid timeoutDialogHandle = Guid.NewGuid();
        transport.NextBeginDialogHandle = timeoutDialogHandle;
        Task<BrokerRequestResult> timeoutSendTask = coordinator.SendRequestAsync(
            "orders",
            requestBytes,
            TimeSpan.FromSeconds(5),
            TestContext.CancellationToken);

        await SpinWaitUntilAsync(() => pendingRequests.PendingCount == 1);
        fakeTime.Advance(TimeSpan.FromSeconds(6));

        await Assert.ThrowsExactlyAsync<RequestTimeoutException>(() => timeoutSendTask);
        Assert.AreEqual(0, pendingRequests.PendingCount);
        Assert.AreEqual(1, txFactory.AutonomousExecutions);
        CollectionAssert.Contains(transport.EndConversationCalls, timeoutDialogHandle);

        // 2. Caller cancellation path -> removes pending handle and calls EndConversationAsync via autonomous transaction
        Guid cancelDialogHandle = Guid.NewGuid();
        transport.NextBeginDialogHandle = cancelDialogHandle;
        using var callerCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        Task<BrokerRequestResult> cancelSendTask = coordinator.SendRequestAsync(
            "orders",
            requestBytes,
            TimeSpan.FromSeconds(30),
            callerCts.Token);

        await SpinWaitUntilAsync(() => pendingRequests.PendingCount == 1);
        await callerCts.CancelAsync();

        await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => cancelSendTask);
        Assert.AreEqual(0, pendingRequests.PendingCount);
        Assert.AreEqual(2, txFactory.AutonomousExecutions);
        CollectionAssert.Contains(transport.EndConversationCalls, cancelDialogHandle);
    }

    [TestMethod]
    public void RequestReplyAndDialogPool_ReflectionChecks_EnforceIspAndZeroDialogPoolDependency()
    {
        Assert.IsNull(
            typeof(IDialogPool).GetMethod("ResolveRoutingOptions"),
            "IDialogPool must not declare ResolveRoutingOptions (moved to EndpointRoutingResolver).");

        Assert.AreEqual(
            1,
            typeof(IDialogPool).GetMethods().Count(static m => m.Name == nameof(IDialogPool.AcquireSlotAsync)),
            "IDialogPool.AcquireSlotAsync should be collapsed to a single method with optional parameters.");
        Assert.AreEqual(
            1,
            typeof(IDialogPool).GetMethods().Count(static m => m.Name == nameof(IDialogPool.RecoverBrokenSlotAsync)),
            "IDialogPool.RecoverBrokenSlotAsync should be collapsed to a single method with optional parameters.");

        ParameterInfo[] coordinatorParams = typeof(RequestReplyCoordinator).GetConstructors().Single().GetParameters();
        Assert.AreEqual(10, coordinatorParams.Length);
        Assert.IsFalse(coordinatorParams.Any(static p => p.ParameterType == typeof(IDialogPool)));
        Assert.IsFalse(coordinatorParams.Any(static p => p.ParameterType == typeof(IDynamicReplyTopologyStore)));
        Assert.IsFalse(coordinatorParams.Any(static p => p.ParameterType == typeof(ServiceBrokerSystemMessageHandler)));
        Assert.IsFalse(coordinatorParams.Any(static p => p.ParameterType == typeof(IHostedService)));
        Assert.IsTrue(coordinatorParams.Any(static p => p.ParameterType == typeof(IReplyEndpointHost)));
        Assert.IsTrue(coordinatorParams.Any(static p => p.ParameterType == typeof(EndpointRoutingResolver)));
        Assert.IsTrue(coordinatorParams.Any(static p => p.ParameterType == typeof(PendingRequestRegistry)));

        ParameterInfo[] replyManagerParams = typeof(ReplyEndpointManager).GetConstructors().Single().GetParameters();
        Assert.AreEqual(6, replyManagerParams.Length);
        Assert.IsFalse(replyManagerParams.Any(static p => p.ParameterType == typeof(IDialogPool)));
        Assert.IsFalse(replyManagerParams.Any(static p => p.ParameterType == typeof(ISubscriptionRegistry)));
        Assert.IsFalse(replyManagerParams.Any(static p => p.ParameterType == typeof(IMessageSerializer)));
        Assert.IsFalse(replyManagerParams.Any(static p => p.ParameterType == typeof(ServiceBrokerSystemMessageHandler)));
        Assert.IsFalse(replyManagerParams.Any(static p => p.ParameterType == typeof(IBrokerTransactionFactory)));
        Assert.IsFalse(replyManagerParams.Any(static p => p.ParameterType == typeof(IServiceBrokerTransport)));
        Assert.IsFalse(replyManagerParams.Any(static p => p.ParameterType == typeof(TimeProvider)));
        Assert.IsTrue(replyManagerParams.Any(static p => p.ParameterType == typeof(ReplyReceiveWorker)));
        Assert.IsTrue(replyManagerParams.Any(static p => p.ParameterType == typeof(PendingRequestRegistry)));
    }

    [TestMethod]
    public async Task AddServiceBrokerService_ResolvesReplyAndBrokerSingletonsAndValidatesOptionsOnStart()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IHostApplicationLifetime, StubHostLifetime>();
        services.AddServiceBrokerService(
            transport => transport.ConnectionString = ValidConnectionString,
            mgmt => mgmt.DefaultDeadLetterPeekCount = 25);

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        EndpointRoutingResolver routingResolver = provider.GetRequiredService<EndpointRoutingResolver>();
        PendingRequestRegistry pendingRegistry = provider.GetRequiredService<PendingRequestRegistry>();
        ReplyReceiveWorker replyWorker = provider.GetRequiredService<ReplyReceiveWorker>();
        ReplyEndpointManager replyManager = provider.GetRequiredService<ReplyEndpointManager>();
        IReplyEndpointHost replyHost = provider.GetRequiredService<IReplyEndpointHost>();
        RequestReplyCoordinator requestCoordinator = provider.GetRequiredService<RequestReplyCoordinator>();
        IRequestCoordinator requestCoordinatorInterface = provider.GetRequiredService<IRequestCoordinator>();

        Assert.IsNotNull(routingResolver);
        Assert.IsNotNull(pendingRegistry);
        Assert.IsNotNull(replyWorker);
        Assert.AreSame(replyManager, replyHost);
        Assert.AreSame(requestCoordinator, requestCoordinatorInterface);
        Assert.AreSame(provider.GetRequiredService<DialogPoolManager>(), provider.GetRequiredService<IDialogPool>());
        Assert.AreSame(provider.GetRequiredService<SubscriptionRegistry>(), provider.GetRequiredService<ISubscriptionRegistry>());
        Assert.IsNotNull(provider.GetRequiredService<MulticastPublishEndpoint>());
        Assert.IsNotNull(provider.GetRequiredService<DeadLetterRouter>());
        Assert.IsNotNull(provider.GetRequiredService<DelayedRetryScheduler>());

        IHostedService[] hosted = provider.GetServices<IHostedService>().ToArray();
        Assert.AreEqual(1, hosted.OfType<ReplyEndpointManager>().Count());

        // Single chained AddOptions<T>().ValidateOnStart() triggers startup validation on invalid config.
        var invalidServices = new ServiceCollection();
        invalidServices.AddLogging();
        invalidServices.AddSingleton<IHostApplicationLifetime, StubHostLifetime>();
        invalidServices.AddServiceBrokerService(transport => transport.ConnectionString = string.Empty);
        await using ServiceProvider invalidProvider = invalidServices.BuildServiceProvider();

        IStartupValidator startupValidator = invalidProvider.GetRequiredService<IStartupValidator>();
        Assert.ThrowsExactly<OptionsValidationException>(() => startupValidator.Validate());
        Assert.ThrowsExactly<OptionsValidationException>(
            () => invalidProvider.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value);
    }

    private static async Task SpinWaitUntilAsync(Func<bool> predicate)
    {
        for (int i = 0; i < 200; i++)
        {
            if (predicate())
            {
                return;
            }

            await Task.Delay(5);
        }

        Assert.IsTrue(predicate(), "Timed out waiting for asynchronous test condition.");
    }

    private sealed class StubReplyEndpointHost(string serviceUri, string queueName, bool isDynamic) : IReplyEndpointHost
    {
        public string? ReplyQueueName => queueName;
        public string? ReplyServiceUri => serviceUri;
        public bool IsDynamicReplyEndpoint => isDynamic;
        public Task<string> EnsureInitializedAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(serviceUri);
    }

    private sealed class StubTopologyProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "test-instance";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            Task.FromResult(model.Endpoints.First(e => e.EndpointName.Equals(endpointName, StringComparison.OrdinalIgnoreCase)));
        public string ResolveTargetServiceUri(string endpointName) =>
            model.Endpoints.First(e => e.EndpointName.Equals(endpointName, StringComparison.OrdinalIgnoreCase)).ServiceUri;
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class EmptySubscriptionRegistry : ISubscriptionRegistry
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

    private sealed class RecordingStubTransactionFactory : IBrokerTransactionFactory
    {
        public int AutonomousExecutions { get; private set; }

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new RecordingStubTransactionContext());

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new RecordingStubTransactionContext());

        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            AutonomousExecutions++;
            await using var tx = new RecordingStubTransactionContext();
            await action(tx, cancellationToken);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            AutonomousExecutions++;
            await using var tx = new RecordingStubTransactionContext();
            return await action(tx, cancellationToken);
        }
    }

    private sealed class RecordingStubTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingStubTransport : IServiceBrokerTransport
    {
        public Guid NextBeginDialogHandle { get; set; } = Guid.NewGuid();
        public List<Guid> EndConversationCalls { get; } = [];

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(NextBeginDialogHandle);

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default)
        {
            EndConversationCalls.Add(conversationHandle);
            return Task.CompletedTask;
        }

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ManualTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private readonly Lock _lock = new();
        private readonly List<ManualTimer> _timers = [];
        private DateTimeOffset _utcNow = startUtc;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_lock)
            {
                return _utcNow;
            }
        }

        public void Advance(TimeSpan delta)
        {
            List<ManualTimer> toFire;
            lock (_lock)
            {
                _utcNow = _utcNow.Add(delta);
                toFire = _timers.Where(t => t.DueAt.HasValue && t.DueAt.Value <= _utcNow).ToList();
                foreach (ManualTimer timer in toFire)
                {
                    timer.ClearSchedule();
                }
            }

            foreach (ManualTimer timer in toFire)
            {
                timer.Invoke();
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(this, callback, state);
            timer.Change(dueTime, period);
            lock (_lock)
            {
                _timers.Add(timer);
            }

            return timer;
        }

        private void RemoveTimer(ManualTimer timer)
        {
            lock (_lock)
            {
                _timers.Remove(timer);
            }
        }

        private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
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

    private sealed class StubHostLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication()
        {
        }
    }
}
