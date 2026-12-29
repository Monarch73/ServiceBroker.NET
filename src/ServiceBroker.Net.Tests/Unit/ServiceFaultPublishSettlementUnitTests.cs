extern alias ServiceAsm;

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Text;
using Google.Protobuf;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceProto = ServiceAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 3 Feature #09 server-side <c>DeliveryNack.fault_publishes</c> Layer 1 validation,
/// Layer 2 ACL authorization (<see cref="GrpcSecurityOptions.ImplicitFaultPublishForConsumers"/>),
/// atomic DLQ + multicast commit on the same SQL transaction, and gRPC frame mapping.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceFaultPublishSettlementUnitTests
{
    private const string OrdersEndpoint = "orders";
    private const string OrderUrn = "urn:message:orders:submit-order:v1";
    private static readonly string OrderFaultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(OrderUrn);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ProcessSettlementAsync_ValidFaultPublish_WritesDlqAndPublishesOnSameTransaction()
    {
        long observedFaults = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, mListener) =>
        {
            if (instrument.Name == "servicebroker.faults.published")
            {
                mListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            string? ep = null;
            string? comp = null;
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName)
                {
                    ep = tag.Value as string;
                }
                else if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent)
                {
                    comp = tag.Value as string;
                }
            }

            if (ep == "orders-atomic-metric" && comp == ServiceBrokerDiagnostics.Components.Service)
            {
                Interlocked.Add(ref observedFaults, measurement);
            }
        });
        listener.Start();

        var logger = new CapturingLogger<MessageSettlementProcessor>();
        var harness = CreateProcessor(
            endpointName: "orders-atomic-metric",
            securityOptions: new GrpcSecurityOptions { Mode = GrpcAuthMode.None },
            logger: logger);

        MessageEnvelope original = CreateOrderEnvelope(harness.Serializer);
        DownstreamPublishItem validFault = CreateValidFaultItem(harness.Serializer, original);
        var tx = new FakeTransactionContext();

        SettlementOutcome outcome = await harness.ProcessDeadLetterAsync(
            tx,
            original,
            [validFault],
            BrokerPrincipal.Anonymous,
            TestContext.CancellationToken);

        Assert.IsTrue(outcome.CommitMessage);
        Assert.IsFalse(outcome.RollbackOuterTransaction);
        Assert.AreEqual(1, tx.SavepointRollbackCount);
        Assert.AreEqual(1, harness.DialogPool.SentMessages.Count); // DLQ message
        Assert.HasCount(1, harness.Dispatcher.PublishedItems);
        Assert.AreSame(tx, harness.Dispatcher.PublishedItems[0].Transaction);
        Assert.IsNotNull(harness.Dispatcher.PublishedItems[0].Envelope, "The envelope parsed at ingress must be handed on.");
        Assert.IsTrue(logger.Entries.Any(e => e.EventId.Id == ServiceBrokerLogEventIds.FaultEventPublished));
        Assert.AreEqual(1, Interlocked.Read(ref observedFaults));
    }

    [TestMethod]
    public async Task ProcessSettlementAsync_Layer1Rejections_RejectBeforeSavepointWithZeroDlqPublishOrPoisonStrike()
    {
        var cases = new (string Name, bool NullParsedEnvelope, bool OriginalIsFault, Func<SystemTextJsonMessageSerializer, MessageEnvelope, DownstreamPublishItem> BuildItem, int? MaxMessageSize, int? MaxBatchSize)[]
        {
            (
                "non-fault URN spoofing",
                false,
                false,
                (ser, orig) => CreateFaultItem(ser, orig, "urn:message:orders:spoofed:v1", ["urn:message:orders:spoofed:v1"], includeFaultKind: true),
                null,
                null),
            (
                "fault URN derived from unrelated message type",
                false,
                false,
                (ser, orig) =>
                {
                    string otherFault = DefaultMessageTypeNameFormatter.FormatFaultUrn("urn:message:billing:charge:v1");
                    return CreateFaultItem(ser, orig, otherFault, [otherFault, Fault.MessageTypeUrn], includeFaultKind: true);
                },
                null,
                null),
            (
                "missing sb-message-kind fault header",
                false,
                false,
                (ser, orig) => CreateFaultItem(ser, orig, OrderFaultUrn, [OrderFaultUrn, Fault.MessageTypeUrn], includeFaultKind: false),
                null,
                null),
            (
                "parsedEnvelope is null",
                true,
                false,
                (ser, orig) => CreateValidFaultItem(ser, orig),
                null,
                null),
            (
                "fault-of-fault delivery",
                false,
                true,
                (ser, orig) => CreateValidFaultItem(ser, orig),
                null,
                null),
            (
                "item exceeds MaxMessageSizeBytes",
                false,
                false,
                (ser, orig) => CreateValidFaultItem(ser, orig),
                128,
                null),
            (
                "aggregate exceeds MaxBatchPayloadBytes",
                false,
                false,
                (ser, orig) => CreateValidFaultItem(ser, orig),
                null,
                128),
            (
                "unparseable fault envelope JSON",
                false,
                false,
                (_, _) => new DownstreamPublishItem([OrderFaultUrn], null, Encoding.UTF8.GetBytes("{bad-json"), Envelope: null),
                null,
                null),
        };

        foreach (var testCase in cases)
        {
            var logger = new CapturingLogger<MessageSettlementProcessor>();
            var harness = CreateProcessor(
                OrdersEndpoint,
                new GrpcSecurityOptions { Mode = GrpcAuthMode.None },
                logger: logger,
                maxMessageSizeBytes: testCase.MaxMessageSize ?? 1024 * 1024,
                maxBatchPayloadBytes: testCase.MaxBatchSize ?? 4 * 1024 * 1024);

            MessageEnvelope original = testCase.OriginalIsFault
                ? CreateFaultEnvelope(harness.Serializer)
                : CreateOrderEnvelope(harness.Serializer);

            DownstreamPublishItem item = testCase.BuildItem(harness.Serializer, original);
            var tx = new FakeTransactionContext();

            SettlementOutcome outcome = await harness.ProcessDeadLetterAsync(
                tx,
                testCase.NullParsedEnvelope ? null : original,
                [item],
                BrokerPrincipal.Anonymous,
                TestContext.CancellationToken);

            Assert.IsFalse(outcome.CommitMessage, $"Case '{testCase.Name}' must not commit.");
            Assert.IsTrue(outcome.RollbackOuterTransaction, $"Case '{testCase.Name}' must roll back cleanly.");
            Assert.AreEqual(0, tx.SavepointRollbackCount, $"Case '{testCase.Name}' must reject BEFORE savepoint rollback.");
            Assert.IsEmpty(harness.DialogPool.SentMessages, $"Case '{testCase.Name}' must not write DLQ.");
            Assert.IsEmpty(harness.Dispatcher.PublishedItems, $"Case '{testCase.Name}' must not publish fault.");
            Assert.IsFalse(harness.PoisonGuard.ShouldQuarantine(harness.Message.ConversationHandle, harness.Message.MessageSequenceNumber, 1, out _, out _), $"Case '{testCase.Name}' must not record a poison strike.");
            Assert.IsTrue(logger.Entries.Any(e => e.EventId.Id == ServiceBrokerLogEventIds.FaultPublishValidationRejected), $"Case '{testCase.Name}' must log EventId 3005.");
        }
    }

    [TestMethod]
    public async Task ProcessSettlementAsync_Layer2AclMatrix_EnforcesImplicitFaultPublishForConsumers()
    {
        var consumeOnlyPrincipal = new BrokerPrincipal(IsAuthenticated: true, "svc-consumer", "ApiKey", new HashSet<string>(StringComparer.OrdinalIgnoreCase));
        var noConsumePrincipal = new BrokerPrincipal(IsAuthenticated: true, "svc-other", "ApiKey", new HashSet<string>(StringComparer.OrdinalIgnoreCase));
        var consumeAndPublishPrincipal = new BrokerPrincipal(IsAuthenticated: true, "svc-full", "ApiKey", new HashSet<string>(StringComparer.OrdinalIgnoreCase));

        List<EndpointAclRule> policies =
        [
            new EndpointAclRule { Principal = "svc-consumer", AllowConsume = [OrdersEndpoint] },
            new EndpointAclRule { Principal = "svc-other", AllowConsume = ["billing"] },
            new EndpointAclRule
            {
                Principal = "svc-full",
                AllowConsume = [OrdersEndpoint],
                AllowPublish = ["urn:fault:*", Fault.MessageTypeUrn],
            },
        ];

        // 1. Implicit=true + AllowConsume only -> ALLOWED
        var implicitAllowed = CreateProcessor(OrdersEndpoint, new GrpcSecurityOptions { Mode = GrpcAuthMode.ApiKey, ImplicitFaultPublishForConsumers = true, Policies = policies });
        MessageEnvelope env1 = CreateOrderEnvelope(implicitAllowed.Serializer);
        var tx1 = new FakeTransactionContext();
        SettlementOutcome outcome1 = await implicitAllowed.ProcessDeadLetterAsync(tx1, env1, [CreateValidFaultItem(implicitAllowed.Serializer, env1)], consumeOnlyPrincipal, TestContext.CancellationToken);
        Assert.IsTrue(outcome1.CommitMessage);
        Assert.HasCount(1, implicitAllowed.Dispatcher.PublishedItems);

        // 2. Implicit=true + missing AllowConsume -> DENIED (zero savepoint/DLQ/publish/poison)
        var implicitDenied = CreateProcessor(OrdersEndpoint, new GrpcSecurityOptions { Mode = GrpcAuthMode.ApiKey, ImplicitFaultPublishForConsumers = true, Policies = policies });
        MessageEnvelope env2 = CreateOrderEnvelope(implicitDenied.Serializer);
        var tx2 = new FakeTransactionContext();
        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
            implicitDenied.ProcessDeadLetterAsync(tx2, env2, [CreateValidFaultItem(implicitDenied.Serializer, env2)], noConsumePrincipal, TestContext.CancellationToken));
        Assert.AreEqual(0, tx2.SavepointRollbackCount);
        Assert.IsEmpty(implicitDenied.DialogPool.SentMessages);
        Assert.IsEmpty(implicitDenied.Dispatcher.PublishedItems);
        Assert.IsFalse(implicitDenied.PoisonGuard.ShouldQuarantine(implicitDenied.Message.ConversationHandle, implicitDenied.Message.MessageSequenceNumber, 1, out _, out _));

        // 3. Implicit=false + AllowConsume only -> DENIED
        var explicitDenied = CreateProcessor(OrdersEndpoint, new GrpcSecurityOptions { Mode = GrpcAuthMode.ApiKey, ImplicitFaultPublishForConsumers = false, Policies = policies });
        MessageEnvelope env3 = CreateOrderEnvelope(explicitDenied.Serializer);
        var tx3 = new FakeTransactionContext();
        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
            explicitDenied.ProcessDeadLetterAsync(tx3, env3, [CreateValidFaultItem(explicitDenied.Serializer, env3)], consumeOnlyPrincipal, TestContext.CancellationToken));
        Assert.AreEqual(0, tx3.SavepointRollbackCount);
        Assert.IsEmpty(explicitDenied.Dispatcher.PublishedItems);

        // 4. Implicit=false + AllowConsume + AllowPublish(urn:fault:* + Fault.MessageTypeUrn) -> ALLOWED
        var explicitAllowed = CreateProcessor(OrdersEndpoint, new GrpcSecurityOptions { Mode = GrpcAuthMode.ApiKey, ImplicitFaultPublishForConsumers = false, Policies = policies });
        MessageEnvelope env4 = CreateOrderEnvelope(explicitAllowed.Serializer);
        var tx4 = new FakeTransactionContext();
        SettlementOutcome outcome4 = await explicitAllowed.ProcessDeadLetterAsync(tx4, env4, [CreateValidFaultItem(explicitAllowed.Serializer, env4)], consumeAndPublishPrincipal, TestContext.CancellationToken);
        Assert.IsTrue(outcome4.CommitMessage);
        Assert.HasCount(1, explicitAllowed.Dispatcher.PublishedItems);
    }

    [TestMethod]
    public async Task GrpcConsumeStreamSession_MapsDeliveryNackFaultPublishesToPayload()
    {
        byte[] payload = Encoding.UTF8.GetBytes("{\"id\":1}");
        var faultOutgoing = new ServiceProto.OutgoingMessage
        {
            EndpointName = string.Empty,
            PartitionKey = "pk-1",
            EnvelopeJsonUtf8 = ByteString.CopyFrom(payload),
        };
        faultOutgoing.MessageTypes.AddRange([OrderFaultUrn, Fault.MessageTypeUrn]);

        var nack = new ServiceProto.DeliveryNack
        {
            DeliveryId = "del-proto",
            Action = ServiceProto.NackAction.DeadLetter,
            DeadLetterReason = (int)DeadLetterReason.NonRetryableException,
            ExceptionType = typeof(InvalidOperationException).FullName!,
            FaultMessage = "boom",
        };
        nack.FaultPublishes.Add(faultOutgoing);
        var frame = new ServiceProto.ConsumeClientFrame { Nack = nack };
        Assert.HasCount(1, frame.Nack.FaultPublishes);

        var initFrame = new ServiceProto.ConsumeClientFrame
        {
            Init = new ServiceProto.ConsumeStreamInit
            {
                EndpointName = OrdersEndpoint,
                InitialCredits = 1,
                ReceiveBatchSize = 1,
                ClientInstanceId = "c-1",
                ApplicationName = "ut",
            },
        };

        var reader = new StubAsyncStreamReader<ServiceProto.ConsumeClientFrame>([initFrame, frame]);
        using GrpcConsumeStreamSession? session = await GrpcConsumeStreamSession.AcceptAsync(reader, new StubServerStreamWriter<ServiceProto.ConsumeServerFrame>(), new SystemTextJsonMessageSerializer(), TestContext.CancellationToken);
        Assert.IsNotNull(session);

        ConsumeClientEvent? nackEvent = null;
        await foreach (ConsumeClientEvent ev in session.ReadClientEventsAsync(TestContext.CancellationToken))
        {
            nackEvent = ev;
        }

        Assert.IsNotNull(nackEvent);
        Assert.AreEqual(ConsumeClientEventKind.Nack, nackEvent.Kind);
        Assert.IsNotNull(nackEvent.Nack);
        Assert.IsNotNull(nackEvent.Nack.FaultPublishes);
        Assert.HasCount(1, nackEvent.Nack.FaultPublishes);
        Assert.AreEqual("pk-1", nackEvent.Nack.FaultPublishes[0].PartitionKey);
        CollectionAssert.AreEqual(new[] { OrderFaultUrn, Fault.MessageTypeUrn }, nackEvent.Nack.FaultPublishes[0].MessageTypes.ToArray());
    }

    private static ProcessorHarness CreateProcessor(
        string endpointName,
        GrpcSecurityOptions securityOptions,
        ILogger<MessageSettlementProcessor>? logger = null,
        int maxMessageSizeBytes = 1024 * 1024,
        int maxBatchPayloadBytes = 4 * 1024 * 1024)
    {
        var topologyOptions = new TopologyOptions
        {
            SchemaName = "sb",
            ServicePrefix = "//sb",
        };
        topologyOptions.Endpoints.Add(new EndpointTopologyDefinition(endpointName, EnableNativePoisonMessageHandling: true));
        TopologyModel model = TopologyModel.Build(topologyOptions);
        EndpointTopologyModel endpoint = model.Endpoints.Single(e => e.EndpointName == endpointName);

        var transport = new FakeBrokerTransport();
        var dialogPool = new FakeDialogPool();
        var dispatcher = new FakeMessageDispatcher();
        var serializer = new SystemTextJsonMessageSerializer();
        var sqlOptions = Options.Create(new SqlServerTransportOptions
        {
            MaxMessageSizeBytes = maxMessageSizeBytes,
            MaxBatchPayloadBytes = maxBatchPayloadBytes,
        });
        var dlqRouter = new DeadLetterRouter(dialogPool, NullLogger<DeadLetterRouter>.Instance);
        var retryScheduler = new DelayedRetryScheduler(new FakeDelayedRetryStore(), transport, serializer);
        var poisonGuard = new PoisonMessageGuard();
        var pipelineState = new ReceivePipelineState(sqlOptions);
        var aclEvaluator = new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions { Grpc = securityOptions }));
        var authorizer = new BrokerAuthorizer(aclEvaluator, NullLogger<BrokerAuthorizer>.Instance);

        var processor = new MessageSettlementProcessor(
            new FakeTopologyStateProvider(model),
            transport,
            dispatcher,
            new NoOpScheduledMessageService(),
            sqlOptions,
            serializer,
            dlqRouter,
            retryScheduler,
            poisonGuard,
            pipelineState,
            authorizer,
            logger ?? NullLogger<MessageSettlementProcessor>.Instance);

        var msg = new ReceivedBrokerMessage(Guid.CreateVersion7(), Guid.CreateVersion7(), 1, "urn:msg", ReadOnlyMemory<byte>.Empty, endpoint.ServiceUri, "urn:contract", 1);
        return new ProcessorHarness(processor, endpoint, msg, serializer, dialogPool, dispatcher, poisonGuard);
    }

    private static MessageEnvelope CreateOrderEnvelope(SystemTextJsonMessageSerializer serializer) =>
        new()
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = OrderUrn,
            MessageTypes = [OrderUrn],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders-api",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new { OrderId = "o-1" }, typeof(object)),
        };

    private static MessageEnvelope CreateFaultEnvelope(SystemTextJsonMessageSerializer serializer) =>
        new()
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = OrderFaultUrn,
            MessageTypes = [OrderFaultUrn, Fault.MessageTypeUrn],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders-api",
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
            },
            Payload = serializer.SerializePayload(new { FaultId = Guid.CreateVersion7() }, typeof(object)),
        };

    private static DownstreamPublishItem CreateValidFaultItem(SystemTextJsonMessageSerializer serializer, MessageEnvelope original) =>
        CreateFaultItem(serializer, original, OrderFaultUrn, [OrderFaultUrn, Fault.MessageTypeUrn], includeFaultKind: true);

    private static DownstreamPublishItem CreateFaultItem(
        SystemTextJsonMessageSerializer serializer,
        MessageEnvelope original,
        string primaryUrn,
        IReadOnlyList<string> messageTypes,
        bool includeFaultKind)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (includeFaultKind)
        {
            headers[ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault;
            headers[ServiceBrokerHeaders.OriginalMessageId] = original.MessageId.ToString("D");
        }

        var faultEnv = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = primaryUrn,
            MessageTypes = messageTypes,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders-worker",
            ContentType = serializer.ContentType,
            Headers = headers,
            Payload = serializer.SerializePayload(new { FaultId = Guid.CreateVersion7(), Message = new { OrderId = "o-1" } }, typeof(object)),
        };

        return new DownstreamPublishItem(messageTypes, null, serializer.SerializeEnvelope(faultEnv), faultEnv);
    }

    private sealed record ProcessorHarness(
        MessageSettlementProcessor Processor,
        EndpointTopologyModel Endpoint,
        ReceivedBrokerMessage Message,
        SystemTextJsonMessageSerializer Serializer,
        FakeDialogPool DialogPool,
        FakeMessageDispatcher Dispatcher,
        PoisonMessageGuard PoisonGuard)
    {
        public Task<SettlementOutcome> ProcessDeadLetterAsync(
            FakeTransactionContext tx,
            MessageEnvelope? parsedEnvelope,
            IReadOnlyList<DownstreamPublishItem>? faultPublishes,
            BrokerPrincipal principal,
            CancellationToken cancellationToken)
        {
            var nack = new DeliveryNackPayload(
                DeliveryId: "del-1",
                Action: DeliveryNackAction.DeadLetter,
                ExceptionType: typeof(InvalidOperationException).FullName!,
                FaultMessage: "boom",
                FaultErrorCode: string.Empty,
                DelaySeconds: 0,
                RetryAttempts: 0,
                DeadLetterReason: (int)DeadLetterReason.NonRetryableException,
                StackTrace: string.Empty,
                ClientHostName: "h1",
                FaultPublishes: faultPublishes);

            return Processor.ProcessSettlementAsync(
                Endpoint,
                tx,
                Message,
                parsedEnvelope,
                redeliveryAttempt: 0,
                savepointName: "sb_msg_0",
                deliveryId: "del-1",
                expectsResponse: false,
                new DeliverySettlement(SettlementKind.Nack, Nack: nack),
                new CreditWindow(1),
                new HashSet<Guid>(),
                cancellationToken,
                principal: principal);
        }
    }

    private sealed class FakeTransactionContext : IBrokerTransactionContext
    {
        public int SavepointRollbackCount { get; private set; }
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            SavepointRollbackCount++;
            return Task.FromResult(true);
        }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeTopologyStateProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "unit-test-svc";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public string ResolveTargetServiceUri(string endpointName) => $"//sb/services/{endpointName}";
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName)
        {
            endpointName = null;
            return false;
        }
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            Task.FromResult(model.Endpoints[0]);
    }

    private sealed class FakeMessageDispatcher : IBrokerMessageDispatcher
    {
        public List<(IBrokerTransactionContext Transaction, IReadOnlyList<string> MessageTypes, ReadOnlyMemory<byte> Payload, MessageEnvelope? Envelope)> PublishedItems { get; } = [];

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
            => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default)
        {
            PublishedItems.Add((transaction, messageTypes, envelopeUtf8Bytes, parsedEnvelope));
            return Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        }
    }

    private sealed class FakeDialogPool : IDialogPool
    {
        public List<ReadOnlyMemory<byte>> SentMessages { get; } = [];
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
            SentMessages.Add(messageBody);
            return Task.CompletedTask;
        }
        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class FakeDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.FromResult<DelayedRetryEntry?>(null);
    }

    private sealed class FakeBrokerTransport : IServiceBrokerTransport
    {
        public List<ReadOnlyMemory<byte>> SentMessages { get; } = [];

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.CreateVersion7());
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            SentMessages.Add(messageBody);
            return Task.CompletedTask;
        }
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
    }

    private sealed class NoOpScheduledMessageService : IScheduledMessageService
    {
        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(EventId EventId, LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue((eventId, logLevel, formatter(state, exception)));
    }

    private sealed class StubAsyncStreamReader<T>(IReadOnlyList<T> items) : Grpc.Core.IAsyncStreamReader<T>
    {
        private int _index = -1;
        public T Current => items[_index];
        public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromResult(++_index < items.Count);
    }

    private sealed class StubServerStreamWriter<T> : Grpc.Core.IServerStreamWriter<T>
    {
        public Grpc.Core.WriteOptions? WriteOptions { get; set; }
        public Task WriteAsync(T message) => Task.CompletedTask;
        public Task WriteAsync(T message, CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
