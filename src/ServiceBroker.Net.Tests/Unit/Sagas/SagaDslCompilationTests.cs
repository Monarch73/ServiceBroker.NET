using System.Collections.Concurrent;
using System.Linq.Expressions;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Activities;
using ServiceBroker.Net.Sagas.Configuration;
using ServiceBroker.Net.Sagas.Diagnostics;
using ServiceBroker.Net.Sagas.Exceptions;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit.Sagas;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SagaDslCompilationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void StateMachine_AutoInitializesDeclaredStatesEventsAndSchedules()
    {
        var machine = new FullOrderStateMachine();

        Assert.IsNotNull(machine.Initial);
        Assert.AreEqual("Initial", machine.Initial.Name);
        Assert.IsNotNull(machine.Final);
        Assert.AreEqual("Final", machine.Final.Name);
        Assert.IsNotNull(machine.AwaitingPayment);
        Assert.AreEqual("AwaitingPayment", machine.AwaitingPayment.Name);
        Assert.IsNotNull(machine.Paid);
        Assert.AreEqual("Paid", machine.Paid.Name);
        Assert.IsNotNull(machine.OrderSubmitted);
        Assert.AreEqual("OrderSubmitted", machine.OrderSubmitted.Name);
        Assert.IsNotNull(machine.PaymentReceived);
        Assert.AreEqual("PaymentReceived", machine.PaymentReceived.Name);
        Assert.IsNotNull(machine.PaymentTimeout);
        Assert.AreEqual("PaymentTimeout", machine.PaymentTimeout.Name);
        Assert.AreEqual("PaymentTimeout.Received", machine.PaymentTimeout.Received.Name);
        Assert.IsNotNull(machine.AllChecksComplete);
        Assert.AreEqual("AllChecksComplete", machine.AllChecksComplete.Name);
        Assert.IsTrue(machine.AllChecksComplete.IsComposite);
    }

    [TestMethod]
    public void StateMachine_CompilesValidGraphWithExpectedDefaults()
    {
        var machine = new FullOrderStateMachine();

        SagaStateMachineGraph<OrderSagaState> graph = machine.CompiledGraph;

        Assert.AreEqual(nameof(FullOrderStateMachine), graph.MachineName);
        Assert.AreEqual(UnhandledEventBehavior.Throw, graph.UnhandledEventBehavior);
        Assert.IsTrue(graph.CompleteWhenFinalized);
        Assert.IsTrue(graph.HasDefaultConstructor);
        Assert.AreEqual(SagaStateMachineGraph<OrderSagaState>.DefaultMaxTransitionDepth, graph.MaxTransitionDepth);
        Assert.IsFalse(machine.PaymentTimeout.UsePublish);
        Assert.IsTrue(machine.PaymentTimeout.UsePartitionKey);
        Assert.AreEqual(TimeSpan.FromMinutes(15), machine.PaymentTimeout.Delay);
        Assert.IsTrue(graph.BehaviorsByStateName.ContainsKey("Initial"));
        Assert.IsTrue(graph.BehaviorsByStateName.ContainsKey("AwaitingPayment"));
        Assert.IsTrue(graph.States.ContainsKey("Paid"));
        Assert.HasCount(1, graph.CompositeEvents);
        Assert.AreEqual(0b11, graph.CompositeEvents[0].AllBitsMask);
        Assert.IsTrue(graph.WhenEnterAnySteps.Count > 0);
        Assert.IsTrue(graph.WhenLeaveAnySteps.Count > 0);
        Assert.IsTrue(graph.FinallySteps.Count > 0);
        Assert.AreEqual("x-sb-saga-schedule-token", SagaHeaders.ScheduleTokenId);
    }

    [TestMethod]
    public void StateMachine_MissingInstanceState_ThrowsConfigurationException()
    {
        var machine = new MissingInstanceStateMachine();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => _ = machine.CompiledGraph);
    }

    [TestMethod]
    public void StateMachine_MissingEventCorrelation_ThrowsConfigurationException()
    {
        var machine = new MissingCorrelationStateMachine();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => _ = machine.CompiledGraph);
    }

    [TestMethod]
    public void StateMachine_UnconfiguredSchedule_ThrowsConfigurationException()
    {
        var machine = new UnconfiguredScheduleStateMachine();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => _ = machine.CompiledGraph);
    }

    [TestMethod]
    public void StateMachine_DuplicateEventMessageType_ThrowsConfigurationException()
    {
        var machine = new DuplicateMessageEventStateMachine();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => _ = machine.CompiledGraph);
    }

    [TestMethod]
    public void StateMachine_MissingParameterlessCtorWithoutSagaFactory_ThrowsConfigurationException()
    {
        var machine = new NoDefaultCtorWithoutFactoryStateMachine();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => _ = machine.CompiledGraph);
    }

    [TestMethod]
    public void StateMachine_MissingParameterlessCtorWithSagaFactory_CompilesCleanly()
    {
        var machine = new NoDefaultCtorWithFactoryStateMachine();

        SagaStateMachineGraph<NoDefaultCtorSagaState> graph = machine.CompiledGraph;

        Assert.IsFalse(graph.HasDefaultConstructor);
        Assert.IsTrue(graph.CorrelationsByEventName["OrderSubmitted"].HasSagaFactory);
    }

    [TestMethod]
    public void StateMachine_CompositeEventWithTooFewOrTooManyEvents_ThrowsConfigurationException()
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => new TooFewCompositeEventsStateMachine());
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => new TooManyCompositeEventsStateMachine());
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => new DuplicateCompositeEventStateMachine());
    }

    [TestMethod]
    public void CorrelationExpressionBuilder_ProducesParameterizedPredicateAndCachedInMemoryMatcher()
    {
        CompiledCorrelationPredicate<OrderSagaState, ExternalOrderMessage> compiled =
            SagaCorrelationExpressionBuilder.Build<OrderSagaState, ExternalOrderMessage, string?>(
                static s => s.ExternalOrderNumber,
                static ctx => ctx.Message.ExternalOrderNumber);

        ConsumeContext<ExternalOrderMessage> matchContext = CreateFakeConsumeContext(new ExternalOrderMessage("EXT-123"));
        Expression<Func<OrderSagaState, bool>>? expression = compiled.PredicateFactory(matchContext);

        Assert.IsNotNull(expression);
        var binary = (BinaryExpression)expression.Body;
        Assert.AreEqual(ExpressionType.Equal, binary.NodeType);
        Assert.IsInstanceOfType<MemberExpression>(binary.Right);
        var boxMember = (MemberExpression)binary.Right;
        Assert.AreEqual(nameof(ParameterBox<string?>.Value), boxMember.Member.Name);
        Assert.IsInstanceOfType<ConstantExpression>(boxMember.Expression);
        var constant = (ConstantExpression)boxMember.Expression;
        Assert.IsInstanceOfType<ParameterBox<string?>>(constant.Value);
        Assert.AreEqual("EXT-123", ((ParameterBox<string?>)constant.Value).Value);

        var matching = new OrderSagaState { CorrelationId = Guid.CreateVersion7(), ExternalOrderNumber = "EXT-123" };
        var nonMatching = new OrderSagaState { CorrelationId = Guid.CreateVersion7(), ExternalOrderNumber = "EXT-999" };

        Assert.IsTrue(compiled.InMemoryPredicate(matching, matchContext));
        Assert.IsFalse(compiled.InMemoryPredicate(nonMatching, matchContext));
        Assert.IsTrue(expression.Compile()(matching));
        Assert.IsFalse(expression.Compile()(nonMatching));

        ConsumeContext<ExternalOrderMessage> nullContext = CreateFakeConsumeContext(new ExternalOrderMessage(null));
        Assert.IsNull(compiled.PredicateFactory(nullContext));
        Assert.IsFalse(compiled.InMemoryPredicate(new OrderSagaState { ExternalOrderNumber = null }, nullContext));
    }

    [TestMethod]
    public void CorrelationExpressionBuilder_EmptyGuid_ThrowsSagaCorrelationException()
    {
        Assert.ThrowsExactly<SagaCorrelationException>(
            () => SagaCorrelationExpressionBuilder.ValidateCorrelationId(Guid.Empty, "OrderSubmitted"));
    }

    [TestMethod]
    public async Task ScheduleTokenIdSeam_HonorsExplicitTokenAcrossAllOutgoingPathsAndRejectsEmptyGuid()
    {
        Guid explicitToken = Guid.CreateVersion7();
        var timeProvider = new ManualTimeProvider(new DateTimeOffset(2026, 12, 26, 12, 0, 0, TimeSpan.Zero));
        var transport = new RecordingGrpcTransport();
        var captured = new ConcurrentQueue<PreparedOutgoingEnvelope>();
        var sink = new RecordingSink(captured);

        var services = new ServiceCollection();
        await using ServiceProvider sp = services.BuildServiceProvider();
        var registry = new MessageTypeRegistry(new DefaultMessageTypeNameFormatter());
        var serializer = new SystemTextJsonMessageSerializer();
        var snapshot = new ClientConfigurationSnapshot(
            new ServiceBrokerClientOptions
            {
                ServiceAddress = new Uri("http://localhost:5001"),
                ApplicationName = "saga-dsl-tests",
            },
            Endpoints: [],
            GlobalConsumeFilterTypes: [],
            GlobalSendFilterTypes: [],
            GlobalPublishFilterTypes: [],
            RequestClients: new Dictionary<Type, RequestClientRegistration>());
        var pipeline = new OutgoingMessagePipeline(
            sp.GetRequiredService<IServiceScopeFactory>(),
            snapshot,
            registry,
            serializer,
            timeProvider);
        var preparer = new BrokerEnvelopePreparer(pipeline, timeProvider);
        var dispatcher = new OutgoingMessageDispatcher(transport, pipeline, timeProvider);
        var buffer = new AtomicOutgoingBuffer(1024 * 1024);

        // 1. BrokerEnvelopePreparer.PrepareScheduleSendAsync honors explicit ScheduleTokenId.
        ScheduledMessageHandle preparedHandle = await preparer.PrepareScheduleSendAsync(
            "orders",
            timeProvider.GetUtcNow().AddMinutes(5),
            new OrderSubmitted(Guid.CreateVersion7(), 10m),
            ctx => ctx.ScheduleTokenId = explicitToken,
            activeScopeProvider: null,
            sink,
            TestContext.CancellationToken);

        Assert.AreEqual(explicitToken, preparedHandle.TokenId);
        Assert.IsTrue(captured.TryDequeue(out PreparedOutgoingEnvelope? preparedEnvelope));
        Assert.AreEqual(explicitToken, preparedEnvelope.ScheduleTokenId);

        // 2. OutgoingMessageDispatcher (via ClientTransportScheduleHelper) honors explicit ScheduleTokenId.
        ScheduledMessageHandle transportHandle = await dispatcher.ScheduleSendAsync(
            "orders",
            timeProvider.GetUtcNow().AddMinutes(5),
            new OrderSubmitted(Guid.CreateVersion7(), 20m),
            ctx => ctx.ScheduleTokenId = explicitToken,
            activeScopeProvider: null,
            TestContext.CancellationToken);

        Assert.AreEqual(explicitToken, transportHandle.TokenId);
        Assert.HasCount(1, transport.Scheduled);
        Assert.AreEqual(explicitToken, transport.Scheduled[0].TokenId);

        // 3. ConsumerOutgoingDispatch honors explicit ScheduleTokenId.
        PreparedOutgoingMessage preparedMsg = CreatePreparedOutgoingMessage(registry, serializer, explicitToken, timeProvider.GetUtcNow().AddMinutes(5));
        ScheduledMessageHandle consumerHandle = await ConsumerOutgoingDispatch.DispatchScheduledAsync(
            preparedMsg,
            BrokerOutgoingOperationKind.Send,
            "orders",
            buffer,
            accessor: null,
            timeProvider,
            TestContext.CancellationToken);

        Assert.AreEqual(explicitToken, consumerHandle.TokenId);
        IReadOnlyList<ScheduledTransportMessage> bufferedSchedules = buffer.SnapshotSchedules();
        Assert.HasCount(1, bufferedSchedules);
        Assert.AreEqual(explicitToken, bufferedSchedules[0].TokenId);

        // 4. Guid.Empty is rejected across all three paths (future and immediate).
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => preparer.PrepareScheduleSendAsync(
                "orders",
                timeProvider.GetUtcNow().AddMinutes(5),
                new OrderSubmitted(Guid.CreateVersion7(), 10m),
                ctx => ctx.ScheduleTokenId = Guid.Empty,
                activeScopeProvider: null,
                sink,
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => dispatcher.ScheduleSendAsync(
                "orders",
                timeProvider.GetUtcNow().AddMinutes(5),
                new OrderSubmitted(Guid.CreateVersion7(), 10m),
                ctx => ctx.ScheduleTokenId = Guid.Empty,
                activeScopeProvider: null,
                TestContext.CancellationToken));

        PreparedOutgoingMessage invalidMsg = CreatePreparedOutgoingMessage(registry, serializer, Guid.Empty, timeProvider.GetUtcNow());
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => ConsumerOutgoingDispatch.DispatchAsync(
                invalidMsg,
                BrokerOutgoingOperationKind.Send,
                "orders",
                buffer,
                accessor: null,
                timeProvider,
                TestContext.CancellationToken));
    }

    [TestMethod]
    public void AddConsumerAndConfigureConsumerByType_ValidateInputsAndBindValidConsumer()
    {
        var configurator = new ServiceBrokerClientConfigurator(new ServiceCollection());

        Assert.ThrowsExactly<ArgumentNullException>(() => configurator.AddConsumer(null!));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => configurator.AddConsumer(typeof(AbstractStubConsumer)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => configurator.AddConsumer(typeof(IConsumer<OrderSubmitted>)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => configurator.AddConsumer(typeof(OpenGenericStubConsumer<>)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => configurator.AddConsumer(typeof(NotAConsumer)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => configurator.AddConsumer(typeof(ValidStubConsumer), new MismatchedConsumerDefinition()));

        configurator.AddConsumer(typeof(ValidStubConsumer), new ValidStubConsumerDefinition());
        Assert.IsTrue(configurator.RegisteredConsumerTypes.Contains(typeof(ValidStubConsumer)));

        configurator.ReceiveEndpoint("orders", ep =>
        {
            Type abstractType = typeof(AbstractStubConsumer);
            Type openGenericType = typeof(OpenGenericStubConsumer<>);
            Type nonConsumerType = typeof(NotAConsumer);
            Type validType = typeof(ValidStubConsumer);

            Assert.ThrowsExactly<ArgumentNullException>(() => ep.ConfigureConsumer(null!));
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ep.ConfigureConsumer(abstractType));
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ep.ConfigureConsumer(openGenericType));
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ep.ConfigureConsumer(nonConsumerType));

            ep.ConfigureConsumer(validType);
        });

        ClientConfigurationSnapshot snapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(new DefaultMessageTypeNameFormatter()),
            new KebabCaseEndpointNameFormatter());
        Assert.HasCount(1, snapshot.Endpoints);
        Assert.IsTrue(snapshot.Endpoints[0].ConsumerBindings.Any(static b => b.ConsumerType == typeof(ValidStubConsumer)));
    }

    [TestMethod]
    public void ClearBufferedOutgoing_DiscardsAllBufferedOperationsAndIsNoOpOutsideScope()
    {
        var accessor = new ConsumeContextAccessor();

        // Safe no-op outside a consume scope.
        accessor.ClearBufferedOutgoing();

        var buffer = new AtomicOutgoingBuffer(1024 * 1024);
        var outgoing = new OutgoingTransportMessage("orders", null, ["urn:test"], new byte[] { 1, 2, 3 });
        buffer.AddSend(outgoing);
        buffer.AddPublish(outgoing);
        buffer.AddScheduled(new ScheduledTransportMessage(Guid.CreateVersion7(), ScheduledTransportOperationKind.Send, outgoing, DateTimeOffset.UtcNow.AddMinutes(1)));
        buffer.SetResponse(new byte[] { 4, 5 });

        using (accessor.PushOutgoingBuffer(buffer))
        {
            ((IBrokerConsumeOutgoingScope)accessor).ClearBufferedOutgoing();
        }

        Assert.AreEqual(0L, buffer.TotalBufferedBytes);
        Assert.HasCount(0, buffer.SnapshotSends());
        Assert.HasCount(0, buffer.SnapshotPublishes());
        Assert.HasCount(0, buffer.SnapshotSchedules());
        Assert.IsNull(buffer.ResponseEnvelopeBytes);
    }

    private static PreparedOutgoingMessage CreatePreparedOutgoingMessage(
        MessageTypeRegistry registry,
        SystemTextJsonMessageSerializer serializer,
        Guid scheduleTokenId,
        DateTimeOffset scheduledUtc)
    {
        var payload = new OrderSubmitted(Guid.CreateVersion7(), 42m);
        RegisteredMessageType reg = registry.Register<OrderSubmitted>();
        var sendCtx = new SendContext<OrderSubmitted>(payload)
        {
            ScheduledEnqueueTime = scheduledUtc,
            ScheduleTokenId = scheduleTokenId,
        };
        var envelope = new MessageEnvelope
        {
            MessageId = sendCtx.MessageId,
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SchemaVersion = 1,
            SentAt = scheduledUtc,
            SourceService = "tests",
            DestinationService = "orders",
            Payload = serializer.SerializePayload(payload, typeof(OrderSubmitted)),
        };
        return new PreparedOutgoingMessage(envelope, serializer.SerializeEnvelope(envelope), reg, sendCtx);
    }

    private static FakeConsumeContext<TMessage> CreateFakeConsumeContext<TMessage>(TMessage message)
        where TMessage : class =>
        new(message);

    private sealed record OrderSubmitted(Guid OrderId, decimal Total);
    private sealed record PaymentReceived(Guid OrderId);
    private sealed record PaymentExpired(Guid OrderId);
    private sealed record FraudChecked(Guid OrderId);
    private sealed record InventoryReserved(Guid OrderId);
    private sealed record ExternalOrderMessage(string? ExternalOrderNumber);
    private sealed record OrderReply(string Status);

    private sealed class OrderSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public Guid? PaymentTimeoutTokenId { get; set; }
        public string? ExternalOrderNumber { get; set; }
        public int ChecksBits { get; set; }
        public decimal TotalAmount { get; set; }
    }

    private sealed class NoDefaultCtorSagaState(Guid correlationId) : ISagaState
    {
        public Guid CorrelationId { get; set; } = correlationId;
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
    }

    private sealed class NoOpActivity : ISagaActivity<OrderSagaState, OrderSubmitted>
    {
        public Task ExecuteAsync(BehaviorContext<OrderSagaState, OrderSubmitted> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class FullOrderStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaState AwaitingPayment { get; private set; } = null!;
        public SagaState Paid { get; private set; } = null!;
        public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;
        public SagaEvent<PaymentReceived> PaymentReceived { get; private set; } = null!;
        public SagaEvent<FraudChecked> FraudChecked { get; private set; } = null!;
        public SagaEvent<InventoryReserved> InventoryReserved { get; private set; } = null!;
        public SagaEvent AllChecksComplete { get; private set; } = null!;
        public SagaSchedule<OrderSagaState, PaymentExpired> PaymentTimeout { get; private set; } = null!;

        public FullOrderStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => OrderSubmitted, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => PaymentReceived, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => FraudChecked, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => InventoryReserved, x => x.CorrelateById(c => c.Message.OrderId));
            Schedule(() => PaymentTimeout, x => x.PaymentTimeoutTokenId, s => s.Delay = TimeSpan.FromMinutes(15));
            CompositeEvent(() => AllChecksComplete, x => x.ChecksBits, FraudChecked, InventoryReserved);

            Initially(
                When(OrderSubmitted)
                    .Then(ctx => ctx.Saga.TotalAmount = ctx.Message.Total)
                    .Activity<NoOpActivity>()
                    .If(ctx => ctx.Message.Total > 1000m, b => b.Publish(ctx => new FraudChecked(ctx.Saga.CorrelationId)))
                    .IfElse(
                        ctx => ctx.Message.Total > 0m,
                        then => then.Schedule(PaymentTimeout, ctx => new PaymentExpired(ctx.Saga.CorrelationId)),
                        elseBranch => elseBranch.Respond(ctx => new OrderReply("zero")))
                    .Switch(
                        ctx => ctx.Message.Total > 100m,
                        sw => sw
                            .WhenCase(true, b => b.TransitionTo(AwaitingPayment))
                            .DefaultCase(b => b.TransitionTo(AwaitingPayment)))
                    .Catch<InvalidOperationException>(c => c.Then(_ => { }).Finalize()));

            During(AwaitingPayment,
                When(PaymentReceived)
                    .Unschedule(PaymentTimeout)
                    .TransitionTo(Paid)
                    .Finalize(),
                When(PaymentTimeout.Received)
                    .Finalize(),
                When(AllChecksComplete)
                    .Then(_ => { }));

            WhenEnterAny(b => b.Then(_ => { }));
            WhenLeaveAny(b => b.Then(_ => { }));
            Finally(b => b.Then(_ => { }));
            SetCompletedWhenFinalized();
        }
    }

    private sealed class MissingInstanceStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;

        public MissingInstanceStateMachine()
        {
            Event(() => OrderSubmitted, x => x.CorrelateById(c => c.Message.OrderId));
        }
    }

    private sealed class MissingCorrelationStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;

        public MissingCorrelationStateMachine()
        {
            InstanceState(x => x.CurrentState);
        }
    }

    private sealed class UnconfiguredScheduleStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaSchedule<OrderSagaState, PaymentExpired> PaymentTimeout { get; private set; } = null!;

        public UnconfiguredScheduleStateMachine()
        {
            InstanceState(x => x.CurrentState);
        }
    }

    private sealed class DuplicateMessageEventStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaEvent<OrderSubmitted> First { get; private set; } = null!;
        public SagaEvent<OrderSubmitted> Second { get; private set; } = null!;

        public DuplicateMessageEventStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => First, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => Second, x => x.CorrelateById(c => c.Message.OrderId));
        }
    }

    private sealed class NoDefaultCtorWithoutFactoryStateMachine : ServiceBrokerStateMachine<NoDefaultCtorSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;

        public NoDefaultCtorWithoutFactoryStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => OrderSubmitted, x => x.CorrelateById(c => c.Message.OrderId));
            Initially(When(OrderSubmitted).TransitionTo(Active));
        }
    }

    private sealed class NoDefaultCtorWithFactoryStateMachine : ServiceBrokerStateMachine<NoDefaultCtorSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;

        public NoDefaultCtorWithFactoryStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => OrderSubmitted, x => x
                .CorrelateById(c => c.Message.OrderId)
                .SetSagaFactory(c => new NoDefaultCtorSagaState(c.Message.OrderId)));
            Initially(When(OrderSubmitted).TransitionTo(Active));
        }
    }

    private sealed class TooFewCompositeEventsStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaEvent<OrderSubmitted> EventA { get; private set; } = null!;
        public SagaEvent Combined { get; private set; } = null!;

        public TooFewCompositeEventsStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => EventA, x => x.CorrelateById(c => c.Message.OrderId));
            CompositeEvent(() => Combined, x => x.ChecksBits, EventA);
        }
    }

    private sealed class TooManyCompositeEventsStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaEvent Combined { get; private set; } = null!;

        public TooManyCompositeEventsStateMachine()
        {
            InstanceState(x => x.CurrentState);
            var events = Enumerable.Range(0, 32).Select(i => new SagaEvent($"E{i}")).ToArray();
            CompositeEvent(() => Combined, x => x.ChecksBits, events);
        }
    }

    private sealed class DuplicateCompositeEventStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaEvent<OrderSubmitted> EventA { get; private set; } = null!;
        public SagaEvent Combined { get; private set; } = null!;

        public DuplicateCompositeEventStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => EventA, x => x.CorrelateById(c => c.Message.OrderId));
            CompositeEvent(() => Combined, x => x.ChecksBits, EventA, EventA);
        }
    }

    private sealed class NotAConsumer;

    private abstract class AbstractStubConsumer : IConsumer<OrderSubmitted>
    {
        public abstract Task ConsumeAsync(ConsumeContext<OrderSubmitted> context, CancellationToken cancellationToken = default);
    }

    private sealed class OpenGenericStubConsumer<TMessage> : IConsumer<TMessage>
        where TMessage : class
    {
        public Task ConsumeAsync(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ValidStubConsumer : IConsumer<OrderSubmitted>
    {
        public Task ConsumeAsync(ConsumeContext<OrderSubmitted> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ValidStubConsumerDefinition : ConsumerDefinition<ValidStubConsumer>;

    private sealed class MismatchedConsumerDefinition : ConsumerDefinition<AbstractStubConsumer>;

    private sealed class RecordingSink(ConcurrentQueue<PreparedOutgoingEnvelope> target) : IBrokerOutgoingSink
    {
        public ValueTask CaptureAsync(PreparedOutgoingEnvelope envelope, CancellationToken cancellationToken = default)
        {
            target.Enqueue(envelope);
            return ValueTask.CompletedTask;
        }

        public bool TryRemoveScheduled(Guid tokenId) => false;
    }

    private sealed class RecordingGrpcTransport : IBrokerGrpcTransport
    {
        public List<ScheduledTransportMessage> Scheduled { get; } = [];

        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(true);
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken)
        {
            Scheduled.Add(message);
            return Task.FromResult(new ScheduledTransportResult(message.TokenId, Guid.CreateVersion7(), message.ScheduledEnqueueTimeUtc));
        }

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => Task.FromResult(true);
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<BrokerRequestTransportResponse> RequestAsync(
            string? destinationEndpoint,
            Guid requestMessageId,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeConsumeContext<TMessage>(TMessage message) : ConsumeContext<TMessage>
        where TMessage : class
    {
        public TMessage Message { get; } = message;
        public Guid MessageId { get; } = Guid.CreateVersion7();
        public string MessageType { get; } = typeof(TMessage).Name;
        public IReadOnlyList<string> MessageTypes { get; } = [typeof(TMessage).Name];
        public int SchemaVersion => 1;
        public Guid? CorrelationId => null;
        public Guid? CausationId => null;
        public Guid? ConversationId => null;
        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;
        public DateTimeOffset? ExpiresAt => null;
        public string SourceService => "tests";
        public string DestinationService => "orders";
        public string? ResponseService => null;
        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>();
        public CancellationToken CancellationToken => CancellationToken.None;
        public ServiceBrokerReceiveInfo BrokerInfo { get; } = new("del-1", Guid.Empty, Guid.Empty, 0, "orders", "orders_contract", 0, 0, DateTimeOffset.UtcNow.AddMinutes(5));

        public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default) where TResponse : class =>
            throw new NotSupportedException();

        public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default) where TResponse : class =>
            throw new NotSupportedException();

        public Task PublishAsync<TEvent>(TEvent message, CancellationToken cancellationToken = default) where TEvent : class =>
            throw new NotSupportedException();

        public Task PublishAsync<TEvent>(TEvent message, Action<PublishContext<TEvent>> configure, CancellationToken cancellationToken = default) where TEvent : class =>
            throw new NotSupportedException();

        public Task PublishBatchAsync<TEvent>(IEnumerable<TEvent> messages, Action<PublishContext<TEvent>>? configureEach = null, CancellationToken cancellationToken = default) where TEvent : class =>
            throw new NotSupportedException();

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TScheduled>(string endpointName, DateTimeOffset scheduledEnqueueTime, TScheduled message, Action<SendContext<TScheduled>>? configure = null, CancellationToken cancellationToken = default) where TScheduled : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TScheduled>(string endpointName, TimeSpan delay, TScheduled message, Action<SendContext<TScheduled>>? configure = null, CancellationToken cancellationToken = default) where TScheduled : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TScheduled>(DateTimeOffset scheduledEnqueueTime, TScheduled message, Action<PublishContext<TScheduled>>? configure = null, CancellationToken cancellationToken = default) where TScheduled : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TScheduled>(TimeSpan delay, TScheduled message, Action<PublishContext<TScheduled>>? configure = null, CancellationToken cancellationToken = default) where TScheduled : class =>
            throw new NotSupportedException();

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
