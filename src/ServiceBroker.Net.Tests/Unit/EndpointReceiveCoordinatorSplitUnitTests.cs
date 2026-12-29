extern alias ServiceAsm;

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Grpc.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceProto = ServiceAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Item #1 Waves 1 &amp; 2 covering <see cref="GrpcConsumeStreamSession"/>,
/// <see cref="MessageSettlementProcessor"/>, and <see cref="EndpointReceiveCoordinator.RunStreamSessionAsync"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class EndpointReceiveCoordinatorSplitUnitTests
{
    private const string ValidConnectionString = "Server=localhost;Database=sb_split_test;Integrated Security=true;TrustServerCertificate=true;";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task GrpcConsumeStreamSession_AcceptAsync_ReturnsNullOnEmptyStream()
    {
        var reader = new StubAsyncStreamReader<ServiceProto.ConsumeClientFrame>([]);
        var writer = new StubServerStreamWriter<ServiceProto.ConsumeServerFrame>();

        GrpcConsumeStreamSession? session = await GrpcConsumeStreamSession.AcceptAsync(
            reader,
            writer,
            new SystemTextJsonMessageSerializer(),
            TestContext.CancellationToken);

        Assert.IsNull(session);
    }

    [TestMethod]
    public async Task GrpcConsumeStreamSession_AcceptAsync_ThrowsInvalidArgumentWhenFirstFrameIsNotInit()
    {
        var reader = new StubAsyncStreamReader<ServiceProto.ConsumeClientFrame>(
        [
            new ServiceProto.ConsumeClientFrame { Drain = new ServiceProto.DrainRequest() },
        ]);
        var writer = new StubServerStreamWriter<ServiceProto.ConsumeServerFrame>();

        RpcException ex = await Assert.ThrowsExactlyAsync<RpcException>(
            () => GrpcConsumeStreamSession.AcceptAsync(reader, writer, new SystemTextJsonMessageSerializer(), TestContext.CancellationToken));

        Assert.AreEqual(StatusCode.InvalidArgument, ex.StatusCode);
    }

    [TestMethod]
    public void GrpcConsumeStreamSession_MapScheduledOutgoingMessage_OutOfRangeUnixMs_ThrowsInvalidArgument()
    {
        long[] invalidTimestamps =
        [
            DateTimeOffset.MinValue.ToUnixTimeMilliseconds() - 1,
            DateTimeOffset.MaxValue.ToUnixTimeMilliseconds() + 1,
            long.MinValue,
            long.MaxValue,
        ];

        foreach (long unixMs in invalidTimestamps)
        {
            var scheduled = new ServiceProto.ScheduledOutgoingMessage
            {
                TokenId = Guid.CreateVersion7().ToString("D"),
                OperationKind = ServiceProto.ScheduledOperationKind.Send,
                ScheduledEnqueueUnixMs = unixMs,
                Message = new ServiceProto.OutgoingMessage
                {
                    EndpointName = "orders",
                    EnvelopeJsonUtf8 = Google.Protobuf.ByteString.CopyFromUtf8("{}"),
                },
            };

            RpcException ex = Assert.ThrowsExactly<RpcException>(
                () => GrpcConsumeStreamSession.MapScheduledOutgoingMessage(scheduled, new SystemTextJsonMessageSerializer()));

            Assert.AreEqual(StatusCode.InvalidArgument, ex.StatusCode);
        }
    }

    [TestMethod]
    public async Task GrpcConsumeStreamSession_SendLeaseExtendedAsync_ToleratesClosedStreamExceptions()
    {
        Exception[] toleratedExceptions =
        [
            new InvalidOperationException("Response stream already completed."),
            new ObjectDisposedException("ServerStreamWriter"),
            new RpcException(new Status(StatusCode.Cancelled, "Stream closed.")),
        ];

        foreach (Exception exception in toleratedExceptions)
        {
            var reader = new StubAsyncStreamReader<ServiceProto.ConsumeClientFrame>(
            [
                new ServiceProto.ConsumeClientFrame
                {
                    Init = new ServiceProto.ConsumeStreamInit
                    {
                        EndpointName = "orders",
                        InitialCredits = 4,
                        ReceiveBatchSize = 2,
                        ClientInstanceId = "client-1",
                        ApplicationName = "ut",
                    },
                },
            ]);
            var writer = new StubServerStreamWriter<ServiceProto.ConsumeServerFrame>
            {
                ExceptionToThrow = exception,
            };

            using GrpcConsumeStreamSession? session = await GrpcConsumeStreamSession.AcceptAsync(
                reader,
                writer,
                new SystemTextJsonMessageSerializer(),
                TestContext.CancellationToken);

            Assert.IsNotNull(session);

            await session.SendLeaseExtendedAsync(
                "delivery-1",
                DateTimeOffset.UtcNow.AddSeconds(30),
                TestContext.CancellationToken);
        }
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_Ack_DispatchesDownstreamSendsPublishesAndResponse()
    {
        using SettlementTestHarness harness = new();
        ReceivedBrokerMessage message = CreateReceivedMessage();
        var endedHandles = new HashSet<Guid>();
        using var creditWindow = new CreditWindow(4);

        byte[] sendBytes = [1, 2, 3];
        byte[] publishBytes = [4, 5, 6];
        byte[] responseBytes = [7, 8, 9];
        var ack = new DeliveryAckPayload(
            DeliveryId: "del-ack",
            DownstreamSends: [new DownstreamSendItem("billing", "pk-1", sendBytes)],
            DownstreamPublishes: [new DownstreamPublishItem(["urn:event:order:created:v1"], "pk-2", publishBytes, Envelope: null)],
            ResponseEnvelopeJsonUtf8: responseBytes);

        SettlementOutcome outcome = await harness.Processor.ProcessSettlementAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            CreateSampleEnvelope(),
            redeliveryAttempt: 0,
            savepointName: "sb_msg_0",
            deliveryId: "del-ack",
            expectsResponse: true,
            new DeliverySettlement(SettlementKind.Ack, Ack: ack),
            creditWindow,
            endedHandles,
            TestContext.CancellationToken);

        Assert.IsTrue(outcome.CommitMessage);
        Assert.IsFalse(outcome.RollbackOuterTransaction);
        Assert.AreEqual(1, harness.Dispatcher.Sends.Count);
        Assert.AreEqual("//servicebroker.net/services/billing", harness.Dispatcher.Sends[0].TargetServiceUri);
        Assert.AreEqual("pk-1", harness.Dispatcher.Sends[0].PartitionKey);
        Assert.AreEqual(1, harness.Dispatcher.Publishes.Count);
        Assert.AreEqual("pk-2", harness.Dispatcher.Publishes[0].PartitionKey);
        Assert.AreEqual(1, harness.Transport.SentMessages.Count);
        Assert.AreEqual(message.ConversationHandle, harness.Transport.SentMessages[0].ConversationHandle);
        Assert.AreEqual(1, harness.Transport.EndConversationCalls.Count);
        Assert.IsTrue(endedHandles.Contains(message.ConversationHandle));
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_NackRequestFault_SendsFaultWhenExpectedAndFallsBackToDlqOtherwise()
    {
        using SettlementTestHarness harness = new();
        ReceivedBrokerMessage message = CreateReceivedMessage();
        MessageEnvelope envelope = CreateSampleEnvelope();
        var endedHandles = new HashSet<Guid>();
        using var creditWindow = new CreditWindow(4);

        var faultNack = new DeliveryNackPayload(
            DeliveryId: "del-fault",
            Action: DeliveryNackAction.RequestFault,
            ExceptionType: typeof(InvalidOperationException).FullName!,
            FaultMessage: "Request failed",
            FaultErrorCode: "E_BAD_REQ",
            DelaySeconds: 0,
            RetryAttempts: 1,
            DeadLetterReason: 0,
            StackTrace: string.Empty,
            ClientHostName: "worker-01");

        SettlementOutcome faultOutcome = await harness.Processor.ProcessSettlementAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            envelope,
            redeliveryAttempt: 0,
            savepointName: "sb_msg_0",
            deliveryId: "del-fault",
            expectsResponse: true,
            new DeliverySettlement(SettlementKind.Nack, Nack: faultNack),
            creditWindow,
            endedHandles,
            TestContext.CancellationToken);

        Assert.IsTrue(faultOutcome.CommitMessage);
        Assert.IsFalse(faultOutcome.RollbackOuterTransaction);
        Assert.AreEqual(1, harness.Transaction.SavepointRollbacks.Count);
        Assert.AreEqual("sb_msg_0", harness.Transaction.SavepointRollbacks[0]);
        Assert.AreEqual(1, harness.Transport.SentMessages.Count);
        Assert.AreEqual(1, harness.Transport.EndConversationCalls.Count);
        Assert.AreEqual(0, harness.DialogPool.SendWithRecoveryCalls.Count);
        Assert.IsTrue(endedHandles.Contains(message.ConversationHandle));

        SettlementOutcome fallbackOutcome = await harness.Processor.ProcessSettlementAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            envelope,
            redeliveryAttempt: 0,
            savepointName: "sb_msg_1",
            deliveryId: "del-fault-fallback",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.Nack, Nack: faultNack),
            creditWindow,
            endedHandles,
            TestContext.CancellationToken);

        Assert.IsTrue(fallbackOutcome.CommitMessage);
        Assert.IsFalse(fallbackOutcome.RollbackOuterTransaction);
        Assert.AreEqual(1, harness.DialogPool.SendWithRecoveryCalls.Count);
        Assert.AreEqual(harness.Endpoint.DeadLetterServiceUri, harness.DialogPool.SendWithRecoveryCalls[0].TargetServiceUri);
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_NackDelayedRedelivery_SchedulesTimerAndCommits()
    {
        using SettlementTestHarness harness = new();
        ReceivedBrokerMessage message = CreateReceivedMessage();
        MessageEnvelope envelope = CreateSampleEnvelope();
        var endedHandles = new HashSet<Guid>();
        using var creditWindow = new CreditWindow(4);

        var delayNack = new DeliveryNackPayload(
            DeliveryId: "del-delay",
            Action: DeliveryNackAction.DelayedRedelivery,
            ExceptionType: typeof(TimeoutException).FullName!,
            FaultMessage: "Try later",
            FaultErrorCode: string.Empty,
            DelaySeconds: 15,
            RetryAttempts: 2,
            DeadLetterReason: 0,
            StackTrace: string.Empty,
            ClientHostName: "worker-01");

        SettlementOutcome outcome = await harness.Processor.ProcessSettlementAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            envelope,
            redeliveryAttempt: 0,
            savepointName: "sb_msg_0",
            deliveryId: "del-delay",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.Nack, Nack: delayNack),
            creditWindow,
            endedHandles,
            TestContext.CancellationToken);

        Assert.IsTrue(outcome.CommitMessage);
        Assert.IsFalse(outcome.RollbackOuterTransaction);
        Assert.AreEqual(1, harness.Transaction.SavepointRollbacks.Count);
        Assert.AreEqual(1, harness.RetryStore.InsertedEntries.Count);
        Assert.AreEqual(1, harness.Transport.TimerCalls.Count);
        Assert.AreEqual(15, harness.Transport.TimerCalls[0].TimeoutSeconds);
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_NackDeadLetter_HandlesSuccessAndSavepointRollbackFailure()
    {
        using SettlementTestHarness harness = new();
        ReceivedBrokerMessage message = CreateReceivedMessage();
        MessageEnvelope envelope = CreateSampleEnvelope();
        var endedHandles = new HashSet<Guid>();
        using var creditWindow = new CreditWindow(4);

        var dlqNack = new DeliveryNackPayload(
            DeliveryId: "del-dlq",
            Action: DeliveryNackAction.DeadLetter,
            ExceptionType: typeof(InvalidOperationException).FullName!,
            FaultMessage: "Permanent failure",
            FaultErrorCode: string.Empty,
            DelaySeconds: 0,
            RetryAttempts: 0,
            DeadLetterReason: (int)DeadLetterReason.NonRetryableException,
            StackTrace: "at Test()",
            ClientHostName: "worker-01");

        SettlementOutcome successOutcome = await harness.Processor.ProcessSettlementAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            envelope,
            redeliveryAttempt: 1,
            savepointName: "sb_msg_0",
            deliveryId: "del-dlq",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.Nack, Nack: dlqNack),
            creditWindow,
            endedHandles,
            TestContext.CancellationToken);

        Assert.IsTrue(successOutcome.CommitMessage);
        Assert.IsFalse(successOutcome.RollbackOuterTransaction);
        Assert.AreEqual(1, harness.DialogPool.SendWithRecoveryCalls.Count);

        harness.Transaction.TryRollbackToSavepointResult = false;
        SettlementOutcome doomedOutcome = await harness.Processor.ProcessSettlementAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            envelope,
            redeliveryAttempt: 1,
            savepointName: "sb_msg_1",
            deliveryId: "del-dlq-doomed",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.Nack, Nack: dlqNack),
            creditWindow,
            endedHandles,
            TestContext.CancellationToken);

        Assert.IsFalse(doomedOutcome.CommitMessage);
        Assert.IsTrue(doomedOutcome.RollbackOuterTransaction);
        Assert.AreEqual(1, harness.PoisonGuard.Count);
        Assert.IsTrue(harness.PoisonGuard.ShouldQuarantine(
            message.ConversationHandle,
            message.MessageSequenceNumber,
            rollbackThreshold: 1,
            out int failureCount,
            out _));
        Assert.AreEqual(1, failureCount);
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_LeaseExpired_ReclaimsCreditRecordsPoisonAndIncrementsExpiration()
    {
        using SettlementTestHarness harness = new();
        ReceivedBrokerMessage message = CreateReceivedMessage();
        var endedHandles = new HashSet<Guid>();
        using var creditWindow = new CreditWindow(2);
        await creditWindow.WaitAsync(TestContext.CancellationToken);
        creditWindow.MarkDelivered();

        Assert.AreEqual(1, creditWindow.CurrentAvailable);
        Assert.AreEqual(1, creditWindow.OutstandingCount);

        SettlementOutcome outcome = await harness.Processor.ProcessSettlementAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            parsedEnvelope: null,
            redeliveryAttempt: 0,
            savepointName: "sb_msg_0",
            deliveryId: "del-expired",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.LeaseExpired),
            creditWindow,
            endedHandles,
            TestContext.CancellationToken);

        Assert.IsFalse(outcome.CommitMessage);
        Assert.IsTrue(outcome.RollbackOuterTransaction);
        Assert.AreEqual(2, creditWindow.CurrentAvailable);
        Assert.AreEqual(0, creditWindow.OutstandingCount);
        Assert.AreEqual(1, harness.PipelineState.LeaseExpirationCount);
        Assert.AreEqual(1, harness.PoisonGuard.Count);
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_QuarantinePoisonMessageAsync_RoutesToDlqAndIncrementsCount()
    {
        using SettlementTestHarness harness = new();
        ReceivedBrokerMessage message = CreateReceivedMessage();

        await harness.Processor.QuarantinePoisonMessageAsync(
            harness.Endpoint,
            harness.Transaction,
            message,
            CreateSampleEnvelope(),
            rollbackCount: 3,
            poisonReason: "Three consecutive outer rollbacks.",
            redeliveryAttempt: 2,
            TestContext.CancellationToken);

        Assert.AreEqual(1, harness.PipelineState.QuarantinedPoisonCount);
        Assert.AreEqual(1, harness.DialogPool.SendWithRecoveryCalls.Count);
        Assert.AreEqual(harness.Endpoint.DeadLetterServiceUri, harness.DialogPool.SendWithRecoveryCalls[0].TargetServiceUri);

        DeadLetterEnvelope dlqEnvelope = DeadLetterRouter.DeserializeDeadLetterEnvelope(
            harness.DialogPool.SendWithRecoveryCalls[0].MessageBody);
        Assert.AreEqual(DeadLetterReason.PoisonMessageQuarantined, dlqEnvelope.Reason);
        Assert.AreEqual(3, dlqEnvelope.Fault.RetryAttempts);
        Assert.AreEqual(2, dlqEnvelope.Fault.RedeliveryAttempts);
    }

    [TestMethod]
    public async Task EndpointReceiveCoordinator_RunStreamSessionAsync_RegistersStreamHandlesDrainAndCleansUp()
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            ReceiveWaitTimeout = TimeSpan.FromSeconds(1),
            ShutdownTimeout = TimeSpan.FromSeconds(2),
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var topologyProvider = new StubTopologyStateProvider(model);
        var transport = new StubServiceBrokerTransport();
        var txFactory = new StubBrokerTransactionFactory();
        var serializer = new SystemTextJsonMessageSerializer();
        var dialogPool = new StubDialogPool();
        using var lifetime = new StubHostApplicationLifetime();

        var dispatcher = new StubBrokerMessageDispatcher();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        var dlqRouter = new DeadLetterRouter(dialogPool);
        var retryScheduler = new DelayedRetryScheduler(new StubDelayedRetryStore(), transport, serializer);
        var poisonGuard = new PoisonMessageGuard();
        using var pipelineState = new ReceivePipelineState(options);
        var settlementProcessor = new MessageSettlementProcessor(
            topologyProvider,
            transport,
            dispatcher,
            new StubScheduledMessageService(),
            options,
            serializer,
            dlqRouter,
            retryScheduler,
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
            systemHandler,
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

        using var session = new FakeConsumeDeliverySession(
            new ConsumeSessionInit("orders", InitialCredits: 2, ReceiveBatchSize: 1, ClientInstanceId: "client-drain-01", ApplicationName: "split-ut"));

        Task runTask = coordinator.RunStreamSessionAsync(session, TestContext.CancellationToken);

        await session.WaitForReceiveLoopStartedAsync(TestContext.CancellationToken);
        Assert.AreEqual(1, pipelineState.ActiveStreamCount);
        IReadOnlyList<ConnectedClientStreamDto> connected = pipelineState.GetConnectedClients();
        Assert.AreEqual(1, connected.Count);
        Assert.AreEqual("orders", connected[0].EndpointName);
        Assert.AreEqual("client-drain-01", connected[0].ClientInstanceId);

        session.EnqueueClientEvent(new ConsumeClientEvent(ConsumeClientEventKind.Drain));
        session.CompleteClientEvents();

        await runTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        Assert.AreEqual(0, pipelineState.ActiveStreamCount);
        Assert.AreEqual(0, pipelineState.GetConnectedClients().Count);
        Assert.AreEqual(1, topologyProvider.RegisteredEndpoints.Count);
    }

    private static ReceivedBrokerMessage CreateReceivedMessage() =>
        new(
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: Guid.CreateVersion7(),
            MessageSequenceNumber: 42,
            MessageTypeName: "//servicebroker.net/v1/messages/envelope",
            MessageBody: "{}"u8.ToArray(),
            ServiceName: "//servicebroker.net/services/orders",
            ContractName: "//servicebroker.net/v1/contracts/messaging",
            QueuingOrder: 1);

    private static MessageEnvelope CreateSampleEnvelope()
    {
        using JsonDocument doc = JsonDocument.Parse("{}");
        return new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:order:v1",
            MessageTypes = ["urn:message:ut:order:v1"],
            SchemaVersion = 1,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/client",
            ResponseService = "//servicebroker.net/services/reply",
            ContentType = "application/json",
            Payload = doc.RootElement.Clone(),
        };
    }

    private sealed class SettlementTestHarness : IDisposable
    {
        public SettlementTestHarness()
        {
            var options = new SqlServerTransportOptions
            {
                ConnectionString = ValidConnectionString,
                DeliveryLeaseTimeout = TimeSpan.FromSeconds(30),
                Endpoints =
                {
                    new EndpointTopologyDefinition("orders"),
                    new EndpointTopologyDefinition("billing"),
                },
            };

            Model = TopologyModel.Build(options.ToTopologyOptions());
            Endpoint = Model.Endpoints.Single(static e => e.EndpointName == "orders");
            TopologyProvider = new StubTopologyStateProvider(Model);
            IOptions<SqlServerTransportOptions> wrappedOptions = Options.Create(options);
            PipelineState = new ReceivePipelineState(wrappedOptions);
            Transport = new StubServiceBrokerTransport();
            Dispatcher = new StubBrokerMessageDispatcher();
            Serializer = new SystemTextJsonMessageSerializer();
            DialogPool = new StubDialogPool();
            RetryStore = new StubDelayedRetryStore();
            PoisonGuard = new PoisonMessageGuard();
            Transaction = new StubBrokerTransactionContext();
            Processor = new MessageSettlementProcessor(
                TopologyProvider,
                Transport,
                Dispatcher,
                new StubScheduledMessageService(),
                wrappedOptions,
                Serializer,
                new DeadLetterRouter(DialogPool),
                new DelayedRetryScheduler(RetryStore, Transport, Serializer),
                PoisonGuard,
                PipelineState,
                new BrokerAuthorizer(new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions())), NullLogger<BrokerAuthorizer>.Instance),
                NullLogger<MessageSettlementProcessor>.Instance,
                TimeProvider.System);
        }

        public TopologyModel Model { get; }
        public EndpointTopologyModel Endpoint { get; }
        public StubTopologyStateProvider TopologyProvider { get; }
        public ReceivePipelineState PipelineState { get; }
        public StubServiceBrokerTransport Transport { get; }
        public StubBrokerMessageDispatcher Dispatcher { get; }
        public SystemTextJsonMessageSerializer Serializer { get; }
        public StubDialogPool DialogPool { get; }
        public StubDelayedRetryStore RetryStore { get; }
        public PoisonMessageGuard PoisonGuard { get; }
        public StubBrokerTransactionContext Transaction { get; }
        public MessageSettlementProcessor Processor { get; }

        public void Dispose()
        {
            PipelineState.Dispose();
            Transaction.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
    }

    private sealed class FakeConsumeDeliverySession(ConsumeSessionInit init) : IConsumeDeliverySession
    {
        private readonly System.Threading.Channels.Channel<ConsumeClientEvent> _events =
            System.Threading.Channels.Channel.CreateUnbounded<ConsumeClientEvent>();
        private readonly TaskCompletionSource _loopStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ConsumeSessionInit Init { get; } = init;

        public void EnqueueClientEvent(ConsumeClientEvent clientEvent) => _events.Writer.TryWrite(clientEvent);

        public void CompleteClientEvents() => _events.Writer.TryComplete();

        public Task WaitForReceiveLoopStartedAsync(CancellationToken cancellationToken) =>
            _loopStarted.Task.WaitAsync(cancellationToken);

        public async IAsyncEnumerable<ConsumeClientEvent> ReadClientEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            _loopStarted.TrySetResult();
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

    private sealed class StubAsyncStreamReader<T>(IReadOnlyList<T> items) : IAsyncStreamReader<T>
    {
        private int _index = -1;

        public T Current => items[_index];

        public Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            _index++;
            return Task.FromResult(_index < items.Count);
        }
    }

    private sealed class StubServerStreamWriter<T> : IServerStreamWriter<T>
    {
        public WriteOptions? WriteOptions { get; set; }
        public Exception? ExceptionToThrow { get; init; }

        public Task WriteAsync(T message) =>
            ExceptionToThrow is not null ? Task.FromException(ExceptionToThrow) : Task.CompletedTask;

        public Task WriteAsync(T message, CancellationToken cancellationToken) =>
            ExceptionToThrow is not null ? Task.FromException(ExceptionToThrow) : Task.CompletedTask;
    }

    private sealed class StubTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public List<string> RegisteredEndpoints { get; } = [];
        public string ServiceInstanceId => "split-ut-svc";
        public ITopologyModel CurrentModel { get; } = model;
        public bool IsInitialized => true;

        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default)
        {
            RegisteredEndpoints.Add(endpointName);
            return Task.FromResult(CurrentModel.Endpoints.Single(e => string.Equals(e.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase)));
        }

        public string ResolveTargetServiceUri(string endpointName) => $"//servicebroker.net/services/{endpointName}";

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class StubHostApplicationLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _started = new();
        private readonly CancellationTokenSource _stopping = new();
        private readonly CancellationTokenSource _stopped = new();

        public CancellationToken ApplicationStarted => _started.Token;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => _stopped.Token;
        public void StopApplication() => _stopping.Cancel();
        public void Dispose()
        {
            _started.Dispose();
            _stopping.Dispose();
            _stopped.Dispose();
        }
    }

    private sealed class StubBrokerTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerConnectionSession>(new StubBrokerConnectionSession());

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubBrokerTransactionContext());

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubBrokerTransactionContext());

        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            await using var tx = new StubBrokerTransactionContext();
            await action(tx, cancellationToken).ConfigureAwait(false);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            await using var tx = new StubBrokerTransactionContext();
            return await action(tx, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class StubBrokerConnectionSession : IBrokerConnectionSession
    {
        public bool IsOpen => true;
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubBrokerTransactionContext());
        public void ClearPoolOnTransientError(Exception exception) { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubBrokerTransactionContext : IBrokerTransactionContext
    {
        public List<string> SavepointRollbacks { get; } = [];
        public bool TryRollbackToSavepointResult { get; set; } = true;

        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            SavepointRollbacks.Add(savepointName);
            return Task.FromResult(TryRollbackToSavepointResult);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubBrokerMessageDispatcher : IBrokerMessageDispatcher
    {
        public List<(string TargetServiceUri, ReadOnlyMemory<byte> Envelope, string? PartitionKey)> Sends { get; } = [];
        public List<(IReadOnlyList<string> MessageTypes, ReadOnlyMemory<byte> Envelope, string? PartitionKey)> Publishes { get; } = [];

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            Sends.Add((targetServiceUri, envelopeUtf8Bytes, partitionKey));
            return Task.CompletedTask;
        }

        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default)
        {
            Publishes.Add((messageTypes, envelopeUtf8Bytes, partitionKey));
            return Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        }
    }

    private sealed class StubServiceBrokerTransport : IServiceBrokerTransport
    {
        public List<(Guid ConversationHandle, string MessageTypeUri, ReadOnlyMemory<byte> Body)> SentMessages { get; } = [];
        public List<Guid> EndConversationCalls { get; } = [];
        public List<(Guid ConversationHandle, int TimeoutSeconds)> TimerCalls { get; } = [];

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.CreateVersion7());

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            SentMessages.Add((conversationHandle, messageTypeUri, messageBody));
            return Task.CompletedTask;
        }

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public async Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default)
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            return [];
        }

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default)
        {
            EndConversationCalls.Add(conversationHandle);
            return Task.CompletedTask;
        }

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default)
        {
            TimerCalls.Add((conversationHandle, timeoutSeconds));
            return Task.CompletedTask;
        }
    }

    private sealed class StubDialogPool : IDialogPool
    {
        public List<(string TargetServiceUri, ReadOnlyMemory<byte> MessageBody)> SendWithRecoveryCalls { get; } = [];
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;

        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new CachedDialogSlot(Guid.CreateVersion7(), DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddMinutes(5), 0));

        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new CachedDialogSlot(Guid.CreateVersion7(), DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddMinutes(5), 0));

        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            SendWithRecoveryCalls.Add((targetServiceUri, messageBody));
            return Task.CompletedTask;
        }

        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class StubDelayedRetryStore : IDelayedRetryStore
    {
        public List<Guid> InsertedEntries { get; } = [];

        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default)
        {
            InsertedEntries.Add(conversationHandle);
            return Task.CompletedTask;
        }

        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.FromResult<DelayedRetryEntry?>(null);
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
