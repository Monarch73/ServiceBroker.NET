using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Reflection;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Isolated unit tests verifying Wave 2 dependency inversion, DI singleton identity,
/// removal of <see cref="BrokerEngine"/> Service-Locator properties, and pure stub-based behavior
/// across <see cref="DeadLetterRouter"/>, <see cref="MulticastPublishEndpoint"/>,
/// <see cref="ServiceBrokerHealthCheck"/>, <see cref="InitiatorBusCleanerWorker"/>, and <see cref="BrokerGrpcService"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceBrokerAbstractionsUnitTests
{
    private const string ValidConnectionString =
        "Server=localhost;Database=sb_abstractions_ut;Integrated Security=true;TrustServerCertificate=true;";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void AddServiceBrokerService_ResolvesSingletonAbstractionsAndSingleHostedServiceInstances()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IHostApplicationLifetime, StubHostApplicationLifetime>();
        services.AddServiceBrokerService(opt => opt.ConnectionString = ValidConnectionString);

        using ServiceProvider provider = services.BuildServiceProvider();

        IDialogPool dialogPool = provider.GetRequiredService<IDialogPool>();
        DialogPoolManager concreteDialogPool = provider.GetRequiredService<DialogPoolManager>();
        Assert.AreSame(concreteDialogPool, dialogPool);

        ISubscriptionRegistry subscriptionRegistry = provider.GetRequiredService<ISubscriptionRegistry>();
        SubscriptionRegistry concreteRegistry = provider.GetRequiredService<SubscriptionRegistry>();
        Assert.AreSame(concreteRegistry, subscriptionRegistry);

        IRequestCoordinator requestCoordinator = provider.GetRequiredService<IRequestCoordinator>();
        RequestReplyCoordinator concreteRequestCoordinator = provider.GetRequiredService<RequestReplyCoordinator>();
        Assert.AreSame(concreteRequestCoordinator, requestCoordinator);

        IReplyEndpointHost replyEndpointHost = provider.GetRequiredService<IReplyEndpointHost>();
        ReplyEndpointManager concreteReplyManager = provider.GetRequiredService<ReplyEndpointManager>();
        Assert.AreSame(concreteReplyManager, replyEndpointHost);

        BrokerEngine engine = provider.GetRequiredService<BrokerEngine>();
        Assert.AreSame(engine, provider.GetRequiredService<ITopologyStateProvider>());
        Assert.AreSame(engine, provider.GetRequiredService<IBrokerMessageDispatcher>());

        IHostedService[] hostedServices = provider.GetServices<IHostedService>().ToArray();
        Assert.AreEqual(10, hostedServices.Length, "Expected exactly 10 IHostedService registrations with zero duplicates.");
        Assert.AreEqual(1, hostedServices.OfType<QueuePoisonHandlingReconcilerWorker>().Count());
        Assert.AreEqual(1, hostedServices.OfType<InitiatorBusCleanerWorker>().Count());
        Assert.AreEqual(1, hostedServices.OfType<TSqlInitiatorCleanerWorker>().Count());
        Assert.AreEqual(1, hostedServices.OfType<GrpcSecurityStartupHostedService>().Count());
        Assert.AreEqual(1, hostedServices.OfType<ManagementSecurityStartupHostedService>().Count());

        DelayedRetryWorker[] retryWorkers = hostedServices.OfType<DelayedRetryWorker>().ToArray();
        Assert.AreEqual(1, retryWorkers.Length);
        Assert.AreSame(provider.GetRequiredService<DelayedRetryWorker>(), retryWorkers[0]);

        ScheduledMessageWorker[] scheduledWorkers = hostedServices.OfType<ScheduledMessageWorker>().ToArray();
        Assert.AreEqual(1, scheduledWorkers.Length);
        Assert.AreSame(provider.GetRequiredService<ScheduledMessageWorker>(), scheduledWorkers[0]);

        TemporaryEndpointReaperWorker[] reaperWorkers = hostedServices.OfType<TemporaryEndpointReaperWorker>().ToArray();
        Assert.AreEqual(1, reaperWorkers.Length);
        Assert.AreSame(provider.GetRequiredService<TemporaryEndpointReaperWorker>(), reaperWorkers[0]);

        ReplyEndpointManager[] replyHosted = hostedServices.OfType<ReplyEndpointManager>().ToArray();
        Assert.AreEqual(1, replyHosted.Length);
        Assert.AreSame(concreteReplyManager, replyHosted[0]);
    }

    [TestMethod]
    public void BrokerEngine_ExposesZeroServiceLocatorProperties()
    {
        Type[] prohibitedPropertyTypes =
        [
            typeof(SqlServerTransportOptions),
            typeof(ISqlConnectionFactory),
            typeof(IServiceBrokerTransport),
            typeof(IBrokerTransactionFactory),
            typeof(DialogPoolManager),
            typeof(IDialogPool),
            typeof(SubscriptionRegistry),
            typeof(ISubscriptionRegistry),
            typeof(MulticastPublishEndpoint),
        ];

        string[] prohibitedPropertyNames =
        [
            "Options",
            "ConnectionFactory",
            "TransactionFactory",
            "Transport",
            "DialogPool",
            "Subscriptions",
            "MulticastPublish",
        ];

        PropertyInfo[] publicProperties = typeof(BrokerEngine).GetProperties(
            BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static);

        foreach (PropertyInfo prop in publicProperties)
        {
            Assert.IsFalse(
                prohibitedPropertyTypes.Contains(prop.PropertyType),
                $"BrokerEngine must not expose Service-Locator property '{prop.Name}' of type '{prop.PropertyType.Name}'.");
            Assert.IsFalse(
                prohibitedPropertyNames.Contains(prop.Name, StringComparer.Ordinal),
                $"BrokerEngine must not expose removed Service-Locator property '{prop.Name}'.");
        }
    }

    [TestMethod]
    public async Task DeadLetterRouter_SendToDeadLetterAsync_DelegatesToStubIDialogPool()
    {
        var dialogPool = new StubDialogPool();
        var fixedNow = new DateTimeOffset(2026, 12, 13, 20, 0, 0, TimeSpan.Zero);
        var router = new DeadLetterRouter(dialogPool, timeProvider: new FixedTimeProvider(fixedNow));

        var options = new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            Endpoints = { new EndpointTopologyDefinition("orders") },
        };
        TopologyModel model = TopologyModel.Build(options.ToTopologyOptions());
        EndpointTopologyModel endpoint = model.Endpoints[0];

        var serializer = new SystemTextJsonMessageSerializer();
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:order:v1",
            MessageTypes = ["urn:message:ut:order:v1"],
            SentAt = fixedNow,
            SourceService = model.BusInitiatorServiceUri,
            DestinationService = endpoint.ServiceUri,
            Payload = serializer.SerializePayload(new SampleOrder(42), typeof(SampleOrder)),
        };

        var received = new ReceivedBrokerMessage(
            Guid.NewGuid(),
            Guid.NewGuid(),
            7,
            model.EnvelopeMessageTypeUri,
            serializer.SerializeEnvelope(envelope),
            endpoint.ServiceUri,
            model.MessagingContractUri,
            1);

        await using var tx = new StubBrokerTransactionContext();
        var fault = new FaultMetadata(
            typeof(InvalidOperationException).FullName!,
            "SQL failed: Password=SecretDlqPassword123;",
            null,
            RetryAttempts: 3,
            RedeliveryAttempts: 1,
            HostName: "ut-host");

        await router.SendToDeadLetterAsync(
            model,
            endpoint,
            tx,
            received,
            envelope,
            DeadLetterReason.RetryExhausted,
            fault,
            TestContext.CancellationToken);

        Assert.AreEqual(1L, router.DeadLetteredCount);
        Assert.AreEqual(1, dialogPool.SendWithRecoveryCalls.Count);
        (string targetService, string? contractUri, ReadOnlyMemory<byte> body) = dialogPool.SendWithRecoveryCalls[0];
        Assert.AreEqual(endpoint.DeadLetterServiceUri, targetService);
        Assert.AreEqual(model.DlqContractUri, contractUri);

        DeadLetterEnvelope dlqEnvelope = DeadLetterRouter.DeserializeDeadLetterEnvelope(body);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, dlqEnvelope.Reason);
        Assert.DoesNotContain("SecretDlqPassword123", dlqEnvelope.Fault.Message, StringComparison.Ordinal);
        Assert.Contains(SensitiveDataRedactor.RedactedPlaceholder, dlqEnvelope.Fault.Message, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task MulticastPublishEndpoint_PublishOnTransactionAsync_UsesStubRegistryAndStubDialogPool()
    {
        var dialogPoolStore = new StubDialogPoolStore();
        var transport = new StubServiceBrokerTransport();
        var registry = new StubSubscriptionRegistry();
        var dialogPool = new StubDialogPool();
        var options = Options.Create(new SqlServerTransportOptions { ConnectionString = ValidConnectionString });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());

        var multicast = new MulticastPublishEndpoint(
            dialogPoolStore,
            transport,
            registry,
            dialogPool,
            options,
            new SystemTextJsonMessageSerializer());

        await using var tx = new StubBrokerTransactionContext();

        // 1. Zero subscribers -> returns 0 and skips dialog pool and transport
        PublishDispatchResult unsubscribed = await multicast.PublishOnTransactionAsync(
            model,
            tx,
            ["urn:message:ut:unsubscribed:v1"],
            "{}"u8.ToArray(),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(new PublishDispatchResult(0, RoutedToAlternate: false), unsubscribed);
        Assert.AreEqual(1L, multicast.UnsubscribedPublishCount);
        Assert.AreEqual(0L, multicast.MulticastSqlSendCount);
        Assert.AreEqual(0, transport.MulticastCalls.Count);

        // 2. Two subscribers -> acquires 2 slots via IDialogPool and sends 1 multicast batch
        registry.SubscribersToReturn =
        [
            "//servicebroker.net/services/billing",
            "//servicebroker.net/services/audit",
        ];

        PublishDispatchResult delivered = await multicast.PublishOnTransactionAsync(
            model,
            tx,
            ["urn:message:ut:order-placed:v1"],
            "{\"ok\":true}"u8.ToArray(),
            partitionKey: "order-1",
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(2, delivered.SubscriberCount);
        Assert.AreEqual(1L, multicast.MulticastSqlSendCount);
        Assert.AreEqual(2, dialogPool.AcquireSlotCalls.Count);
        Assert.AreEqual(1, transport.MulticastCalls.Count);
        Assert.AreEqual(2, transport.MulticastCalls[0].Handles.Count);
    }

    [TestMethod]
    public async Task ServiceBrokerHealthCheck_UsesStubTopologyStateProviderAndCatalogStore()
    {
        var options = new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            Endpoints =
            {
                new EndpointTopologyDefinition("orders"),
                new EndpointTopologyDefinition("billing"),
            },
        };
        TopologyModel model = TopologyModel.Build(options.ToTopologyOptions());
        var topologyProvider = new StubTopologyStateProvider(model, "stub-svc-01");
        var failingCatalogStore = new FailingStubBrokerCatalogStore("SqlSecretPass99!");
        using var lifetime = new StubHostApplicationLifetime();
        using var pipelineState = new ReceivePipelineState(Options.Create(options));

        var healthCheck = new ServiceBrokerHealthCheck(topologyProvider, failingCatalogStore, pipelineState, lifetime);

        HealthCheckResult failed = await healthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, failed.Status);
        Assert.AreEqual("stub-svc-01", failed.Data["serviceInstanceId"]);
        Assert.AreEqual(2, failed.Data["configuredEndpoints"]);
        Assert.AreEqual(1, failingCatalogStore.ReadAttempts);
        Assert.IsFalse(failed.Description?.Contains("SqlSecretPass99!", StringComparison.Ordinal) == true);

        lifetime.StopApplication();
        HealthCheckResult stopping = await healthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, stopping.Status);
        Assert.AreEqual(1, failingCatalogStore.ReadAttempts, "Stopping state must short-circuit without calling ReadReadinessSnapshotAsync.");
    }

    [TestMethod]
    public async Task InitiatorBusCleanerWorker_ExecuteAsync_InvalidatesHandleViaStubIDialogPool()
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            SchemaName = "sb",
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var topologyProvider = new StubTopologyStateProvider(model, "stub-cleaner-01")
        {
            IsInitialized = false,
        };
        var dialogPool = new StubDialogPool();
        var txFactory = new StubBrokerTransactionFactory();
        var transport = new StubServiceBrokerTransport();

        Guid expectedHandle = Guid.NewGuid();
        transport.EnqueueReceiveBatch(
        [
            new ReceivedBrokerMessage(
                Guid.NewGuid(),
                expectedHandle,
                1,
                ServiceBrokerSystemMessageTypes.EndDialog,
                ReadOnlyMemory<byte>.Empty,
                model.BusInitiatorServiceUri,
                model.MessagingContractUri,
                1),
        ]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        transport.OnEndConversation = handle =>
        {
            if (handle == expectedHandle)
            {
                cts.Cancel();
            }
        };

        using var worker = new InitiatorBusCleanerWorker(
            topologyProvider,
            dialogPool,
            txFactory,
            transport,
            options,
            new ServiceBrokerSystemMessageHandler(transport),
            NullLogger<InitiatorBusCleanerWorker>.Instance);

        await worker.StartAsync(cts.Token);
        try
        {
            await (worker.ExecuteTask ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        }
        catch (OperationCanceledException)
        {
            // Expected once EndDialog batch completes and cancels cts.
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }

        Assert.AreEqual(1, topologyProvider.InitializeCalls);
        Assert.AreEqual(1, dialogPool.InvalidatedHandles.Count);
        Assert.AreEqual((model.SchemaName, expectedHandle), dialogPool.InvalidatedHandles[0]);
        Assert.IsTrue(transport.EndConversationHandles.Contains(expectedHandle));
    }

    [TestMethod]
    public async Task BrokerGrpcService_RegisterEndpointAndRequest_DelegateToStubAbstractions()
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            DefaultRequestTimeout = TimeSpan.FromSeconds(12),
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var topologyProvider = new StubTopologyStateProvider(model, "stub-grpc-01");
        var dispatcher = new StubBrokerMessageDispatcher();
        var subscriptions = new StubSubscriptionRegistry();
        var requestCoordinator = new StubRequestCoordinator();
        var serializer = new SystemTextJsonMessageSerializer();
        var transport = new StubServiceBrokerTransport();
        var txFactory = new StubBrokerTransactionFactory();
        var dialogPool = new StubDialogPool();
        using var lifetime = new StubHostApplicationLifetime();

        using var pipelineState = new ReceivePipelineState(options);
        var poisonGuard = new PoisonMessageGuard();
        var settlementProcessor = new MessageSettlementProcessor(
            topologyProvider,
            transport,
            dispatcher,
            new StubScheduledMessageService(),
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(new StubDelayedRetryStore(), transport, serializer),
            poisonGuard,
            pipelineState,
            new BrokerAuthorizer(new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions())), NullLogger<BrokerAuthorizer>.Instance),
            NullLogger<MessageSettlementProcessor>.Instance);
        var receiveWorker = new EndpointReceiveWorker(
            topologyProvider,
            txFactory,
            transport,
            options,
            serializer,
            new ServiceBrokerSystemMessageHandler(transport),
            poisonGuard,
            settlementProcessor,
            pipelineState,
            NullLogger<EndpointReceiveWorker>.Instance);
        var coordinator = new EndpointReceiveCoordinator(
            topologyProvider,
            pipelineState,
            receiveWorker,
            options,
            lifetime,
            NullLogger<EndpointReceiveCoordinator>.Instance);

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddGrpc();
        builder.Services.AddSingleton<ITopologyStateProvider>(topologyProvider);
        builder.Services.AddSingleton<IBrokerMessageDispatcher>(dispatcher);
        builder.Services.AddSingleton<IScheduledMessageService>(new StubScheduledMessageService());
        builder.Services.AddSingleton<ISubscriptionRegistry>(subscriptions);
        builder.Services.AddSingleton<IRequestCoordinator>(requestCoordinator);
        builder.Services.AddSingleton<IEndpointReceiveCoordinator>(coordinator);
        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton<IMessageSerializer>(serializer);

        await using WebApplication testApp = builder.Build();
        testApp.MapServiceBrokerGrpc();
        await testApp.StartAsync(TestContext.CancellationToken);

        IServer server = testApp.Services.GetRequiredService<IServer>();
        string grpcAddress = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
        using var clientTransport = new GrpcBrokerTransport(new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri(grpcAddress),
        });

        // 1. RegisterEndpoint delegates to ITopologyStateProvider and ISubscriptionRegistry
        await clientTransport.RegisterEndpointAsync(
            new ClientEndpointRegistration(
                EndpointName: "orders",
                ConcurrencyLimit: 4,
                ReceiveBatchSize: 2,
                ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
                EnableNativePoisonMessageHandling: true,
                PoisonRollbackThreshold: 2,
                UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
                ExpiredMessagePolicy: ExpiredMessagePolicy.MoveToDeadLetter,
                ConsumerBindings:
                [
                    new ConsumerMessageBinding(typeof(SampleConsumer), typeof(SampleOrder), "urn:message:ut:order:v1"),
                ],
                EndpointConsumeFilterTypes: [],
                ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
                DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled),
            TestContext.CancellationToken);

        Assert.AreEqual(1, topologyProvider.RegisteredEndpoints.Count);
        Assert.AreEqual("orders", topologyProvider.RegisteredEndpoints[0]);
        Assert.AreEqual(1, subscriptions.UpsertCalls.Count);
        Assert.AreEqual("orders", subscriptions.UpsertCalls[0].EndpointName);

        // 2. Request delegates to IRequestCoordinator with the supplied timeout
        Guid reqMsgId = Guid.CreateVersion7();
        var reqEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = reqMsgId,
            MessageType = "urn:message:ut:ping:v1",
            MessageTypes = ["urn:message:ut:ping:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/broker/reply/stub",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new SampleOrder(9), typeof(SampleOrder)),
        };
        ReadOnlyMemory<byte> reqBytes = serializer.SerializeEnvelope(reqEnvelope);

        requestCoordinator.NextResult = new BrokerRequestResult(IsFault: false, "{\"reply\":1}"u8.ToArray());
        BrokerRequestTransportResponse okResponse = await clientTransport.RequestAsync(
            "orders",
            reqMsgId,
            reqBytes,
            TimeSpan.FromSeconds(5),
            TestContext.CancellationToken);

        Assert.IsFalse(okResponse.IsFault);
        Assert.AreEqual("{\"reply\":1}", System.Text.Encoding.UTF8.GetString(okResponse.EnvelopeJsonUtf8.Span));
        Assert.AreEqual(TimeSpan.FromSeconds(5), requestCoordinator.LastTimeout);

        // 3. RequestFaultException from IRequestCoordinator maps to canonical IsFault = true envelope
        requestCoordinator.ExceptionToThrow = new RequestFaultException(
            reqMsgId,
            "System.InvalidOperationException",
            "Remote fault occurred",
            "E_REMOTE");

        BrokerRequestTransportResponse faultResponse = await clientTransport.RequestAsync(
            "orders",
            reqMsgId,
            reqBytes,
            TimeSpan.FromSeconds(5),
            TestContext.CancellationToken);

        Assert.IsTrue(faultResponse.IsFault);
        MessageEnvelope faultEnvelope = serializer.DeserializeEnvelope(faultResponse.EnvelopeJsonUtf8);
        Assert.AreEqual(ReplyEndpointManager.RequestFaultMessageTypeUrn, faultEnvelope.MessageType);

        await testApp.StopAsync(TestContext.CancellationToken);
    }

    private sealed record SampleOrder(int OrderId);

    private sealed class SampleConsumer : IConsumer<SampleOrder>
    {
        public Task ConsumeAsync(ConsumeContext<SampleOrder> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class StubHostApplicationLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication() => _stopping.Cancel();

        public void Dispose() => _stopping.Dispose();
    }

    private sealed class FailingStubBrokerCatalogStore(string secretPassword) : IBrokerCatalogStore
    {
        public int ReadAttempts { get; private set; }

        public string TargetDescription => "db.local/sb_abstractions_ut";

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(
            string schemaName,
            int maxTransmissionQueueErrors,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(
            string schemaName,
            bool checkTransmissionQueue,
            bool checkDeadLetterDepth,
            CancellationToken cancellationToken = default)
        {
            ReadAttempts++;
            throw new InvalidOperationException($"Simulated outage Password={secretPassword};Server=db.local");
        }
    }

    private sealed class StubTopologyStateProvider(TopologyModel model, string serviceInstanceId) : ITopologyStateProvider
    {
        public string ServiceInstanceId { get; } = serviceInstanceId;

        public ITopologyModel CurrentModel { get; } = model;

        public bool IsInitialized { get; set; } = true;

        public int InitializeCalls { get; private set; }

        public List<string> RegisteredEndpoints { get; } = [];

        public Task InitializeAsync(CancellationToken cancellationToken = default)
        {
            InitializeCalls++;
            IsInitialized = true;
            return Task.CompletedTask;
        }

        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default)
        {
            RegisteredEndpoints.Add(endpointName);
            return Task.FromResult(TopologyModel.BuildEndpointModel(CurrentModel.ServicePrefix, endpointName, enableNativePoisonHandling));
        }

        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(CurrentModel.ServicePrefix, endpointName);

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class StubBrokerMessageDispatcher : IBrokerMessageDispatcher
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

    private sealed class StubDialogPool : IDialogPool
    {
        public long RotationCount => 0;

        public long NewBrokerRecoveryCount => 0;

        public List<(string TargetServiceUri, int SlotIndex)> AcquireSlotCalls { get; } = [];

        public List<(string TargetServiceUri, string? ContractUri, ReadOnlyMemory<byte> Body)> SendWithRecoveryCalls { get; } = [];

        public List<(string SchemaName, Guid Handle)> InvalidatedHandles { get; } = [];

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;

        public Task<CachedDialogSlot> AcquireSlotAsync(
            ITopologyModel model,
            string targetServiceUri,
            int slotIndex,
            string? contractUri = null,
            CancellationToken cancellationToken = default)
        {
            AcquireSlotCalls.Add((targetServiceUri, slotIndex));
            DateTimeOffset now = DateTimeOffset.UtcNow;
            return Task.FromResult(new CachedDialogSlot(Guid.NewGuid(), now, now.AddMinutes(5), 0));
        }

        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(
            ITopologyModel model,
            string targetServiceUri,
            int slotIndex,
            Guid failedHandle,
            string? contractUri = null,
            CancellationToken cancellationToken = default)
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            return Task.FromResult(new CachedDialogSlot(Guid.NewGuid(), now, now.AddMinutes(5), 0));
        }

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
            SendWithRecoveryCalls.Add((targetServiceUri, contractUri, messageBody));
            return Task.CompletedTask;
        }

        public Task InvalidateHandleAsync(
            string schemaName,
            Guid conversationHandle,
            IBrokerTransactionContext? transaction = null,
            CancellationToken cancellationToken = default)
        {
            InvalidatedHandles.Add((schemaName, conversationHandle));
            return Task.CompletedTask;
        }

        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class StubSubscriptionRegistry : ISubscriptionRegistry
    {
        public IReadOnlyList<string> SubscribersToReturn { get; set; } = [];

        public List<(string SchemaName, string SubscriberServiceUri, string EndpointName)> UpsertCalls { get; } = [];

        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }

        public Task UpsertSubscriptionBindingsAsync(
            string schemaName,
            string subscriberServiceUri,
            string endpointName,
            IReadOnlyList<SubscriptionBinding> bindings,
            CancellationToken cancellationToken = default)
        {
            UpsertCalls.Add((schemaName, subscriberServiceUri, endpointName));
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
            string schemaName,
            IReadOnlyList<string> messageTypes,
            Func<MessageRoutingContext> getRoutingContext,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(SubscribersToReturn);

        public void InvalidateCache()
        {
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
            string schemaName,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);

        public Task<bool> DeleteSubscriptionAsync(
            string schemaName,
            string messageType,
            string subscriberService,
            string? bindingKey = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<int> DeleteSubscriptionsForServiceAsync(
            string schemaName,
            string subscriberService,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
    }

    private sealed class StubRequestCoordinator : IRequestCoordinator
    {
        public string? ReplyQueueName => "q_reply_stub";

        public string? ReplyServiceUri => "//servicebroker.net/services/broker/reply/stub";

        public bool IsDynamicReplyEndpoint => true;

        public BrokerRequestResult NextResult { get; set; } = new(false, ReadOnlyMemory<byte>.Empty);

        public Exception? ExceptionToThrow { get; set; }

        public TimeSpan LastTimeout { get; private set; }

        public Task<BrokerRequestResult> SendRequestAsync(
            string? destinationEndpoint,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken = default)
        {
            LastTimeout = timeout;
            if (ExceptionToThrow is not null)
            {
                Exception ex = ExceptionToThrow;
                ExceptionToThrow = null;
                throw ex;
            }

            return Task.FromResult(NextResult);
        }
    }

    private sealed class StubBrokerTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubBrokerConnectionSession : IBrokerConnectionSession
    {
        public bool IsOpen => true;
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubBrokerTransactionContext());
        public void ClearPoolOnTransientError(Exception exception) { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubBrokerTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerConnectionSession>(new StubBrokerConnectionSession());
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubBrokerTransactionContext());
        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubBrokerTransactionContext());
        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            Task.FromResult(default(TResult)!);
    }

    private sealed class StubDialogPoolStore : IDialogPoolStore
    {
        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) => Task.FromResult<PersistedDialogSlot?>(null);
        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.FromResult(Guid.Empty);
        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlySet<Guid>>(new HashSet<Guid>());
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>(StringComparer.OrdinalIgnoreCase));
    }

    private sealed class StubDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.FromResult<DelayedRetryEntry?>(null);
    }

    private sealed class StubServiceBrokerTransport : IServiceBrokerTransport
    {
        private readonly ConcurrentQueue<IReadOnlyList<ReceivedBrokerMessage>> _batches = new();

        public List<(IReadOnlyList<Guid> Handles, string MessageType, ReadOnlyMemory<byte> Body)> MulticastCalls { get; } = [];

        public List<Guid> EndConversationHandles { get; } = [];

        public Action<Guid>? OnEndConversation { get; set; }

        public void EnqueueReceiveBatch(IReadOnlyList<ReceivedBrokerMessage> batch) => _batches.Enqueue(batch);

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            MulticastCalls.Add((conversationHandles, messageTypeUri, messageBody));
            return Task.CompletedTask;
        }

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public async Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize = SqlServiceBrokerTransport.MaxReceiveBatchSize, int waitTimeoutMs = 5_000, CancellationToken cancellationToken = default)
        {
            if (_batches.TryDequeue(out IReadOnlyList<ReceivedBrokerMessage>? batch))
            {
                return batch;
            }

            await Task.Delay(25, cancellationToken).ConfigureAwait(false);
            return [];
        }

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default)
        {
            EndConversationHandles.Add(conversationHandle);
            OnEndConversation?.Invoke(conversationHandle);
            return Task.CompletedTask;
        }

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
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
