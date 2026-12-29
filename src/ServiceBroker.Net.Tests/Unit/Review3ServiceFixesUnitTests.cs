using System.Net;
using System.Reflection;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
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
/// Unit regression tests for Review 3 Service fixes (B1, B2, M3, M5).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Review3ServiceFixesUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task UseServiceBrokerPortIsolationEnforcesHttpAndGrpcPortBoundaries()
    {
        const int httpPort = 5000;
        const int grpcPort = 5001;

        using ServiceProvider sp = new ServiceCollection().BuildServiceProvider();
        var isolatedBuilder = new ApplicationBuilder(sp);
        isolatedBuilder.UseServiceBrokerPortIsolation(httpPort, grpcPort);
        bool terminalInvoked = false;
        isolatedBuilder.Run(ctx =>
        {
            terminalInvoked = true;
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            return Task.CompletedTask;
        });
        RequestDelegate app = isolatedBuilder.Build();

        // 1. Port mismatch: REST / WebUI on grpcPort -> 404
        terminalInvoked = false;
        var restOnGrpc = new DefaultHttpContext();
        restOnGrpc.Connection.LocalPort = grpcPort;
        restOnGrpc.Request.Path = "/api/v1/overview";
        await app(restOnGrpc);
        Assert.AreEqual(StatusCodes.Status404NotFound, restOnGrpc.Response.StatusCode);
        Assert.IsFalse(terminalInvoked);

        // 2. Port mismatch: gRPC on httpPort -> 404
        terminalInvoked = false;
        var grpcOnHttp = new DefaultHttpContext();
        grpcOnHttp.Connection.LocalPort = httpPort;
        grpcOnHttp.Request.Path = "/servicebroker.v1.BrokerService/Send";
        await app(grpcOnHttp);
        Assert.AreEqual(StatusCodes.Status404NotFound, grpcOnHttp.Response.StatusCode);
        Assert.IsFalse(terminalInvoked);

        // 3. gRPC on grpcPort -> allowed
        terminalInvoked = false;
        var grpcOnGrpc = new DefaultHttpContext();
        grpcOnGrpc.Connection.LocalPort = grpcPort;
        grpcOnGrpc.Request.Path = "/servicebroker.v1.BrokerService/Send";
        await app(grpcOnGrpc);
        Assert.AreEqual(StatusCodes.Status200OK, grpcOnGrpc.Response.StatusCode);
        Assert.IsTrue(terminalInvoked);

        // 4. REST / WebUI on httpPort -> allowed
        terminalInvoked = false;
        var webUiOnHttp = new DefaultHttpContext();
        webUiOnHttp.Connection.LocalPort = httpPort;
        webUiOnHttp.Request.Path = "/";
        await app(webUiOnHttp);
        Assert.AreEqual(StatusCodes.Status200OK, webUiOnHttp.Response.StatusCode);
        Assert.IsTrue(terminalInvoked);

        // 5. LocalPort == 0 (TestServer / WebApplicationFactory) -> pass through
        terminalInvoked = false;
        var testServerCtx = new DefaultHttpContext();
        testServerCtx.Connection.LocalPort = 0;
        testServerCtx.Request.Path = "/servicebroker.v1.BrokerService/Send";
        await app(testServerCtx);
        Assert.AreEqual(StatusCodes.Status200OK, testServerCtx.Response.StatusCode);
        Assert.IsTrue(terminalInvoked);

        // 6. Same port (httpPort == grpcPort) -> pass through unchanged
        var sharedBuilder = new ApplicationBuilder(sp);
        IApplicationBuilder returned = sharedBuilder.UseServiceBrokerPortIsolation(5000, 5000);
        Assert.AreSame(sharedBuilder, returned);
        bool sharedInvoked = false;
        sharedBuilder.Run(ctx =>
        {
            sharedInvoked = true;
            ctx.Response.StatusCode = StatusCodes.Status200OK;
            return Task.CompletedTask;
        });
        RequestDelegate sharedApp = sharedBuilder.Build();

        var sharedGrpc = new DefaultHttpContext();
        sharedGrpc.Connection.LocalPort = 5000;
        sharedGrpc.Request.Path = "/servicebroker.v1.BrokerService/Send";
        await sharedApp(sharedGrpc);
        Assert.AreEqual(StatusCodes.Status200OK, sharedGrpc.Response.StatusCode);
        Assert.IsTrue(sharedInvoked);
    }

    [TestMethod]
    public async Task SystemMessageHandlerIgnoresDialogStateErrorsOnEndDialogAndError()
    {
        var transport = new DialogStateThrowingTransport();
        var handler = new ServiceBrokerSystemMessageHandler(transport, NullLogger<ServiceBrokerSystemMessageHandler>.Instance);

        var handle1 = Guid.NewGuid();
        bool endDialogCallbackInvoked = false;
        var endDialogMsg = new ReceivedBrokerMessage(
            ConversationGroupId: Guid.NewGuid(),
            ConversationHandle: handle1,
            MessageSequenceNumber: 1,
            MessageTypeName: ServiceBrokerSystemMessageTypes.EndDialog,
            MessageBody: ReadOnlyMemory<byte>.Empty,
            ServiceName: "//servicebroker.net/services/orders",
            ContractName: "//servicebroker.net/v1/contracts/messaging",
            QueuingOrder: 1);

        await using var fakeTx = new FakeTransactionContext();
        bool handledEnd = await handler.TryHandleAsync(
            fakeTx,
            endDialogMsg,
            onEndDialog: (h, _) =>
            {
                Assert.AreEqual(handle1, h);
                endDialogCallbackInvoked = true;
                return Task.CompletedTask;
            },
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(handledEnd);
        Assert.IsTrue(endDialogCallbackInvoked);

        var handle2 = Guid.NewGuid();
        bool errorCallbackInvoked = false;
        var errorMsg = new ReceivedBrokerMessage(
            ConversationGroupId: Guid.NewGuid(),
            ConversationHandle: handle2,
            MessageSequenceNumber: 2,
            MessageTypeName: ServiceBrokerSystemMessageTypes.Error,
            MessageBody: "<Error xmlns=\"http://schemas.microsoft.com/SQL/ServiceBroker/Error\"><Code>-8429</Code><Description>Closed</Description></Error>"u8.ToArray(),
            ServiceName: "//servicebroker.net/services/orders",
            ContractName: "//servicebroker.net/v1/contracts/messaging",
            QueuingOrder: 2);

        bool handledError = await handler.TryHandleAsync(
            fakeTx,
            errorMsg,
            onDialogError: (h, info, _) =>
            {
                Assert.AreEqual(handle2, h);
                Assert.AreEqual(-8429, info.Code);
                errorCallbackInvoked = true;
                return Task.CompletedTask;
            },
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(handledError);
        Assert.IsTrue(errorCallbackInvoked);
        Assert.AreEqual(2, transport.EndConversationAttempts);
    }

    [TestMethod]
    public void TopologyScriptGeneratorEmitsGrantSelectOnDlqQueuesOnlyWhenIncluded()
    {
        var options = new TopologyOptions();
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(options);

        string grantsWithDlq = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, "sb_service_runtime", includeDlqReceiveGrant: true);
        string grantsWithoutDlq = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, "sb_service_runtime", includeDlqReceiveGrant: false);

        StringAssert.Contains(grantsWithDlq, "GRANT RECEIVE ON [sb].[q_orders_dlq] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantsWithDlq, "GRANT SELECT ON [sb].[q_orders_dlq] TO [sb_service_runtime];", StringComparison.Ordinal);
        Assert.IsFalse(grantsWithoutDlq.Contains("GRANT RECEIVE ON [sb].[q_orders_dlq]", StringComparison.Ordinal));
        Assert.IsFalse(grantsWithoutDlq.Contains("GRANT SELECT ON [sb].[q_orders_dlq]", StringComparison.Ordinal));
    }

    [TestMethod]
    public async Task BrokerGrpcServiceMapsIncompatibleSchemaRequestFaultAndConsumeStreamExceptions()
    {
        // 1. IncompatibleSchemaVersionException -> FailedPrecondition
        RpcException? schemaMismatch = BrokerGrpcService.MapToRpcException(new IncompatibleSchemaVersionException(databaseVersion: 2, maxSupportedVersion: 1));
        Assert.IsNotNull(schemaMismatch);
        Assert.AreEqual(StatusCode.FailedPrecondition, schemaMismatch.StatusCode);

        // 2. RequestFaultException -> canonical BrokerResponseMessage { IsFault = true } with scrubbed secret
        var connectionFactory = new FailingConnectionFactory();
        var transport = new NoOpTransport();
        IOptions<SqlServerTransportOptions> options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_unit;Integrated Security=true;TrustServerCertificate=true;",
            ProvisioningMode = ProvisioningMode.AutoCreate,
        });

        var txFactory = new SqlBrokerTransactionFactory(connectionFactory);
        var dialogPoolStore = new SqlDialogPoolStore(txFactory);
        var subscriptionStore = new SqlSubscriptionStore(txFactory);
        var delayedRetryStore = new SqlDelayedRetryStore();
        var dynamicReplyStore = new SqlDynamicReplyTopologyStore(txFactory);
        using var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, options);
        using var subscriptions = new SubscriptionRegistry(subscriptionStore, options);
        var multicast = new MulticastPublishEndpoint(dialogPoolStore, transport, subscriptions, dialogPool, options, new SystemTextJsonMessageSerializer());
        using var engine = new BrokerEngine(
            connectionFactory,
            txFactory,
            new TopologyProvisioner(connectionFactory),
            dialogPool,
            multicast,
            options);
        var serializer = new SystemTextJsonMessageSerializer();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        using var lifetime = new TestHostApplicationLifetime();
        using var pipelineState = new ReceivePipelineState(options);
        var poisonGuard = new PoisonMessageGuard();
        var settlementProcessor = new MessageSettlementProcessor(
            engine,
            transport,
            engine,
            new StubScheduledMessageService(),
            options,
            serializer,
            new DeadLetterRouter(dialogPool),
            new DelayedRetryScheduler(delayedRetryStore, transport, serializer),
            poisonGuard,
            pipelineState,
            new BrokerAuthorizer(new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions())), NullLogger<BrokerAuthorizer>.Instance),
            NullLogger<MessageSettlementProcessor>.Instance);
        var receiveWorker = new EndpointReceiveWorker(
            engine,
            txFactory,
            transport,
            options,
            serializer,
            systemHandler,
            poisonGuard,
            settlementProcessor,
            pipelineState,
            NullLogger<EndpointReceiveWorker>.Instance);
        var coordinator = new EndpointReceiveCoordinator(
            engine,
            pipelineState,
            receiveWorker,
            options,
            lifetime,
            NullLogger<EndpointReceiveCoordinator>.Instance);
        var pendingRequests = new PendingRequestRegistry();
        var replyWorker = new ReplyReceiveWorker(
            txFactory,
            transport,
            options,
            serializer,
            systemHandler,
            pendingRequests,
            NullLogger<ReplyReceiveWorker>.Instance);
        using var replyManager = new ReplyEndpointManager(
            engine,
            dynamicReplyStore,
            options,
            replyWorker,
            pendingRequests,
            NullLogger<ReplyEndpointManager>.Instance);
        var requestCoordinator = new RequestReplyCoordinator(
            replyManager,
            engine,
            subscriptions,
            new EndpointRoutingResolver(options),
            txFactory,
            transport,
            options,
            serializer,
            pendingRequests);

        var grpcService = new BrokerGrpcService(
            engine,
            engine,
            new StubScheduledMessageService(),
            subscriptions,
            requestCoordinator,
            coordinator,
            options,
            serializer);

        Guid requestMessageId = Guid.CreateVersion7();
        Guid correlationId = Guid.CreateVersion7();
        var requestEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = requestMessageId,
            MessageType = "urn:message:ut:ping:v1",
            MessageTypes = ["urn:message:ut:ping:v1"],
            SchemaVersion = 1,
            CorrelationId = correlationId,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/system/reply/test",
            ResponseService = "//servicebroker.net/services/system/reply/test",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new PingPayload("hi"), typeof(PingPayload)),
        };

        var faultEx = new RequestFaultException(
            requestMessageId,
            "System.InvalidOperationException",
            "SQL failed: Password=UltraSecretPassword123;User Id=sa",
            errorCode: "E_FAULT");

        BrokerRequestResult faultResponse = grpcService.CreateRequestFaultResult(requestEnvelope, faultEx);
        Assert.IsTrue(faultResponse.IsFault);
        MessageEnvelope roundTrippedEnvelope = serializer.DeserializeEnvelope(faultResponse.EnvelopeJsonUtf8);
        Assert.AreEqual(ReplyEndpointManager.RequestFaultMessageTypeUrn, roundTrippedEnvelope.MessageType);
        Assert.AreEqual("fault", roundTrippedEnvelope.Headers[ServiceBrokerHeaders.MessageKind]);
        Assert.AreEqual("System.InvalidOperationException", roundTrippedEnvelope.Headers[ServiceBrokerHeaders.FaultExceptionType]);
        Assert.DoesNotContain("UltraSecretPassword123", roundTrippedEnvelope.Headers[ServiceBrokerHeaders.FaultMessage], StringComparison.Ordinal);
        Assert.Contains("[REDACTED]", roundTrippedEnvelope.Headers[ServiceBrokerHeaders.FaultMessage], StringComparison.Ordinal);

        var faultPayload = (RequestFaultPayload)serializer.DeserializePayload(roundTrippedEnvelope.Payload, typeof(RequestFaultPayload));
        Assert.AreEqual(requestMessageId, faultPayload.RequestMessageId);
        Assert.AreEqual("E_FAULT", faultPayload.ErrorCode);
        Assert.DoesNotContain("UltraSecretPassword123", faultPayload.Message, StringComparison.Ordinal);

        // 3. ConsumeStream maps ServiceBrokerConfigurationException -> InvalidArgument over loopback HTTP/2 Kestrel (zero SQL)
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddGrpc();
        builder.Services.AddSingleton<ITopologyStateProvider>(engine);
        builder.Services.AddSingleton<IBrokerMessageDispatcher>(engine);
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
        await using IBrokerConsumeStream stream = await clientTransport.OpenConsumeStreamAsync(
            new ClientEndpointRegistration(
                EndpointName: "bad endpoint!; DROP TABLE",
                ConcurrencyLimit: 4,
                ReceiveBatchSize: 1,
                ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
                EnableNativePoisonMessageHandling: true,
                PoisonRollbackThreshold: 3,
                UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
                ExpiredMessagePolicy: ExpiredMessagePolicy.MoveToDeadLetter,
                ConsumerBindings: [],
                EndpointConsumeFilterTypes: [],
                ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
                DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled),
            TestContext.CancellationToken);

        ServiceBrokerConfigurationException configEx = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
        {
            await foreach (ConsumeServerEvent _ in stream.ReadEventsAsync(TestContext.CancellationToken))
            {
            }
        });
        RpcException? rpcEx = configEx.InnerException as RpcException;
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.InvalidArgument, rpcEx.StatusCode);
        await testApp.StopAsync(TestContext.CancellationToken);
    }

    private static SqlException CreateSqlException(int errorNumber, string message)
    {
        ConstructorInfo? errorCtor = typeof(SqlError)
            .GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)
            .FirstOrDefault(c => c.GetParameters().Length >= 7 && c.GetParameters()[0].ParameterType == typeof(int));
        Assert.IsNotNull(errorCtor, "Expected internal SqlError constructor.");

        ParameterInfo[] parameters = errorCtor.GetParameters();
        var args = new object?[parameters.Length];
        args[0] = errorNumber;
        args[1] = (byte)0;
        args[2] = (byte)16;
        args[3] = "localhost";
        args[4] = message;
        args[5] = "proc";
        args[6] = 1;
        for (int i = 7; i < parameters.Length; i++)
        {
            args[i] = parameters[i].ParameterType.IsValueType
                ? Activator.CreateInstance(parameters[i].ParameterType)
                : null;
        }

        var sqlError = (SqlError)errorCtor.Invoke(args);
        ConstructorInfo collectionCtor = typeof(SqlErrorCollection)
            .GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic, null, Type.EmptyTypes, null)!;
        var collection = (SqlErrorCollection)collectionCtor.Invoke(null);
        MethodInfo addMethod = typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic)!;
        addMethod.Invoke(collection, [sqlError]);

        MethodInfo createException = typeof(SqlException).GetMethod(
            "CreateException",
            BindingFlags.Static | BindingFlags.NonPublic,
            null,
            [typeof(SqlErrorCollection), typeof(string)],
            null)!;
        return (SqlException)createException.Invoke(null, [collection, "16.0.0"])!;
    }

    private sealed record PingPayload(string Text);

    private sealed class DialogStateThrowingTransport : IServiceBrokerTransport
    {
        private int _endAttempts;

        public int EndConversationAttempts => Volatile.Read(ref _endAttempts);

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
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);

        public Task EndConversationAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int? errorCode = null,
            string? errorDescription = null,
            CancellationToken cancellationToken = default)
        {
            int attempt = Interlocked.Increment(ref _endAttempts);
            int errorNum = attempt == 1 ? 8426 : 8429;
            return Task.FromException(CreateSqlException(errorNum, $"Dialog handle {conversationHandle} already closed ({errorNum})."));
        }

        public Task BeginConversationTimerAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int timeoutSeconds,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class FailingConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromException<SqlConnection>(new InvalidOperationException("Simulated SQL outage."));

        public string DescribeTarget() => "localhost/sb_test_unit";
    }

    private sealed class NoOpTransport : IServiceBrokerTransport
    {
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
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);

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

    private sealed class FakeTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class TestHostApplicationLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();
        private readonly CancellationTokenSource _stopped = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => _stopped.Token;

        public void StopApplication() => _stopping.Cancel();

        public void Dispose()
        {
            _stopping.Dispose();
            _stopped.Dispose();
        }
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
