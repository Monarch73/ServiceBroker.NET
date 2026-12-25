using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies Wave 1 Feature #09 contracts: <see cref="Fault"/> and <see cref="Fault{TMessage}"/> serialization,
/// deterministic <c>urn:fault:</c> formatting and truncation, anti-spoofing and nested-fault rejection,
/// polymorphic fault registry hierarchies, and default no-op lifecycle observer interfaces.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class FaultContractAndFormatterUnitTests
{
    [TestMethod]
    public void FormatMessageType_FaultOfDefaultMessage_ReturnsDeterministicFaultUrn()
    {
        var formatter = new DefaultMessageTypeNameFormatter();

        string innerUrn = formatter.FormatMessageType(typeof(SubmitOrder));
        string faultUrn = formatter.FormatMessageType(typeof(Fault<SubmitOrder>));

        Assert.AreEqual($"urn:fault:{innerUrn}", faultUrn);
    }

    [TestMethod]
    public void FormatMessageType_FaultOfExplicitAttributeMessage_UsesExplicitInnerUrn()
    {
        var formatter = new DefaultMessageTypeNameFormatter();

        string faultUrn = formatter.FormatMessageType(typeof(Fault<ExplicitOrderCommand>));

        Assert.AreEqual("urn:fault:urn:acme:orders:explicit-order:v2", faultUrn);
    }

    [TestMethod]
    public void Register_FaultWithCustomFormatter_DerivesFaultUrnFromCustomFormatter()
    {
        var registry = new MessageTypeRegistry(new CustomTestFormatter());

        RegisteredMessageType reg = registry.Register<Fault<SubmitOrder>>();

        Assert.AreEqual("urn:fault:urn:custom:submit-order:v3", reg.PrimaryUrn);
        Assert.AreEqual(Fault.MessageTypeUrn, reg.MessageTypes[^1]);
        Assert.IsTrue(registry.TryGetClrType("urn:fault:urn:custom:submit-order:v3", out Type? resolved));
        Assert.AreEqual(typeof(Fault<SubmitOrder>), resolved);
    }

    [TestMethod]
    public void FormatFaultUrn_ExactMaxLength_DoesNotTruncate()
    {
        const string prefix = "urn:message:ns:";
        const string suffix = ":v1";
        int bodyLength = DefaultMessageTypeNameFormatter.MaxUrnLength - DefaultMessageTypeNameFormatter.FaultUrnPrefix.Length - prefix.Length - suffix.Length;
        string innerUrn = $"{prefix}{new string('a', bodyLength)}{suffix}";

        string result = DefaultMessageTypeNameFormatter.FormatFaultUrn(innerUrn);

        Assert.AreEqual(DefaultMessageTypeNameFormatter.MaxUrnLength, result.Length);
        Assert.AreEqual($"{DefaultMessageTypeNameFormatter.FaultUrnPrefix}{innerUrn}", result);
    }

    [TestMethod]
    public void FormatFaultUrn_ExceedsMaxLength_TruncatesDeterministicallyWithSha256Suffix()
    {
        string innerUrnA = $"urn:message:ns:{new string('a', 235)}:v1";
        string innerUrnB = $"urn:message:ns:{new string('a', 234)}b:v1";

        string truncatedA1 = DefaultMessageTypeNameFormatter.FormatFaultUrn(innerUrnA);
        string truncatedA2 = DefaultMessageTypeNameFormatter.FormatFaultUrn(innerUrnA);
        string truncatedB = DefaultMessageTypeNameFormatter.FormatFaultUrn(innerUrnB);

        Assert.AreEqual(truncatedA1, truncatedA2);
        Assert.AreNotEqual(truncatedA1, truncatedB);
        Assert.IsLessThanOrEqualTo(DefaultMessageTypeNameFormatter.MaxUrnLength, truncatedA1.Length);
        Assert.IsLessThanOrEqualTo(DefaultMessageTypeNameFormatter.MaxUrnLength, truncatedB.Length);
        Assert.StartsWith(DefaultMessageTypeNameFormatter.FaultUrnPrefix, truncatedA1, StringComparison.Ordinal);
        DefaultMessageTypeNameFormatter.ValidateUrn(truncatedA1, requireCanonicalMessageFormat: false);
        DefaultMessageTypeNameFormatter.ValidateUrn(truncatedB, requireCanonicalMessageFormat: false);
    }

    [TestMethod]
    [DataRow("urn:fault:urn:message:orders:submit-order:v1", true)]
    [DataRow(Fault.MessageTypeUrn, true)]
    [DataRow("urn:message:orders:submit-order:v1", false)]
    [DataRow("urn:FAULT:urn:message:orders:submit-order:v1", false)]
    [DataRow("", false)]
    [DataRow(null, false)]
    public void IsFaultUrn_ClassifiesFaultAndNonFaultUrns(string? urn, bool expected)
    {
        Assert.AreEqual(expected, DefaultMessageTypeNameFormatter.IsFaultUrn(urn));
    }

    [TestMethod]
    public void IsFaultMessageType_ClassifiesFaultAndNonFaultClrTypes()
    {
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsFaultMessageType(typeof(Fault)));
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsFaultMessageType(typeof(Fault<SubmitOrder>)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsFaultMessageType(typeof(SubmitOrder)));
    }

    [TestMethod]
    public void IsClosedGenericFaultType_ClassifiesClosedFaultGenericOnly()
    {
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(typeof(Fault<SubmitOrder>)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(typeof(Fault<>)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(typeof(Fault)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(typeof(SubmitOrder)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(typeof(List<SubmitOrder>)));
    }

    [TestMethod]
    public void IsFaultEnvelope_ClassifiesByPrimaryUrnHierarchyUrnOrMessageKindHeader()
    {
        var baseEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:submit-order:v1",
            MessageTypes = ["urn:message:orders:submit-order:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders",
            ContentType = "application/json",
            Payload = default,
        };

        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsFaultEnvelope(baseEnvelope));
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsFaultEnvelope(baseEnvelope with { MessageType = "urn:fault:urn:message:orders:submit-order:v1" }));
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsFaultEnvelope(baseEnvelope with { MessageTypes = ["urn:message:orders:submit-order:v1", Fault.MessageTypeUrn] }));
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsFaultEnvelope(baseEnvelope with
        {
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = "FAULT",
            },
        }));
    }

    [TestMethod]
    public void DeriveFaultMessageTypes_ReturnsOrderedDistinctFaultHierarchyEndingWithCatchAll()
    {
        IReadOnlyList<string> derived = DefaultMessageTypeNameFormatter.DeriveFaultMessageTypes([
            "urn:message:orders:gold-order-placed:v1",
            "urn:message:orders:order-event-base:v1",
            "urn:message:orders:gold-order-placed:v1",
        ]);

        CollectionAssert.AreEqual(
            new[]
            {
                "urn:fault:urn:message:orders:gold-order-placed:v1",
                "urn:fault:urn:message:orders:order-event-base:v1",
                Fault.MessageTypeUrn,
            },
            derived.ToArray());
    }

    [TestMethod]
    public void TryDeriveAllowedFaultUrns_DerivesValidSetAndRejectsInvalidOrNestedFaultUrns()
    {
        var multiType = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:gold-order-placed:v1",
            MessageTypes = ["urn:message:orders:gold-order-placed:v1", "urn:message:orders:order-event-base:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders",
            ContentType = "application/json",
            Payload = default,
        };

        Assert.IsTrue(DefaultMessageTypeNameFormatter.TryDeriveAllowedFaultUrns(multiType, out HashSet<string> multiAllowed));
        CollectionAssert.AreEquivalent(
            new[]
            {
                "urn:fault:urn:message:orders:gold-order-placed:v1",
                "urn:fault:urn:message:orders:order-event-base:v1",
                Fault.MessageTypeUrn,
            },
            multiAllowed.ToArray());

        MessageEnvelope primaryOnly = multiType with { MessageTypes = [] };
        Assert.IsTrue(DefaultMessageTypeNameFormatter.TryDeriveAllowedFaultUrns(primaryOnly, out HashSet<string> primaryAllowed));
        CollectionAssert.AreEquivalent(
            new[] { "urn:fault:urn:message:orders:gold-order-placed:v1", Fault.MessageTypeUrn },
            primaryAllowed.ToArray());

        MessageEnvelope invalidUrn = multiType with { MessageTypes = ["not a urn"] };
        Assert.IsFalse(DefaultMessageTypeNameFormatter.TryDeriveAllowedFaultUrns(invalidUrn, out _));

        MessageEnvelope nestedFault = multiType with { MessageTypes = ["urn:fault:urn:message:orders:submit-order:v1"] };
        Assert.IsFalse(DefaultMessageTypeNameFormatter.TryDeriveAllowedFaultUrns(nestedFault, out _));
    }

    [TestMethod]
    public void NestedFaultAndSpoofedFaultUrn_ThrowServiceBrokerConfigurationException()
    {
        var formatter = new DefaultMessageTypeNameFormatter();
        var registry = new MessageTypeRegistry(formatter);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => formatter.FormatMessageType(typeof(Fault<Fault>)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => formatter.FormatMessageType(typeof(Fault<Fault<SubmitOrder>>)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => registry.Register<Fault<Fault>>());
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => registry.Register<Fault<Fault<SubmitOrder>>>());
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => DefaultMessageTypeNameFormatter.FormatFaultUrn("urn:fault:urn:message:orders:submit-order:v1"));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => DefaultMessageTypeNameFormatter.FormatFaultUrn(Fault.MessageTypeUrn));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => formatter.FormatMessageType(typeof(SpoofedFaultPrefixMessage)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => registry.Register<SpoofedFaultPrefixMessage>());
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => formatter.FormatMessageType(typeof(SpoofedCatchAllFaultMessage)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => registry.Register<SpoofedCatchAllFaultMessage>());

        var spoofingRegistry = new MessageTypeRegistry(new SpoofingFormatter());
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => spoofingRegistry.Register<SubmitOrder>());
    }

    [TestMethod]
    public void Register_FaultOfPolymorphicMessage_BuildsFullFaultHierarchyEndingWithCatchAllFault()
    {
        var registry = new MessageTypeRegistry();

        RegisteredMessageType reg = registry.Register<Fault<GoldOrderPlaced>>();

        Assert.AreEqual("urn:fault:urn:message:orders:gold-order-placed:v1", reg.PrimaryUrn);
        Assert.HasCount(4, reg.MessageTypes);
        Assert.AreEqual("urn:fault:urn:message:orders:gold-order-placed:v1", reg.MessageTypes[0]);
        Assert.AreEqual("urn:fault:urn:message:orders:order-event-base:v1", reg.MessageTypes[1]);
        Assert.AreEqual("urn:fault:urn:message:orders:order-event:v1", reg.MessageTypes[2]);
        Assert.AreEqual(Fault.MessageTypeUrn, reg.MessageTypes[3]);
        Assert.IsTrue(registry.TryGetClrType(reg.PrimaryUrn, out Type? resolved));
        Assert.AreEqual(typeof(Fault<GoldOrderPlaced>), resolved);
    }

    [TestMethod]
    public void SystemTextJsonSerializer_RoundTripsTypedFaultAndCatchAllFault()
    {
        var registry = new MessageTypeRegistry();
        var serializer = new SystemTextJsonMessageSerializer();
        var originalTimestamp = new DateTimeOffset(2026, 12, 25, 12, 0, 0, TimeSpan.Zero);
        var faultId = Guid.CreateVersion7();
        var faultedMessageId = Guid.CreateVersion7();

        var faultEvent = new Fault<ExplicitOrderCommand>
        {
            FaultId = faultId,
            FaultedMessageId = faultedMessageId,
            Timestamp = originalTimestamp,
            FaultedMessageTypes = ["urn:acme:orders:explicit-order:v2"],
            Exceptions =
            [
                new FaultExceptionInfo(
                    typeof(InvalidOperationException).FullName ?? nameof(InvalidOperationException),
                    "Order validation failed.",
                    StackTrace: null,
                    Source: "Orders.Service"),
            ],
            Host = new FaultHostInfo("node-01", "orders-worker", "instance-42", "orders"),
            Message = new ExplicitOrderCommand("ORD-123"),
        };

        MessageEnvelope envelope = serializer.CreateEnvelope(faultEvent, registry, "orders-worker");
        ReadOnlyMemory<byte> wireBytes = serializer.SerializeEnvelope(envelope);
        MessageEnvelope decodedEnvelope = serializer.DeserializeEnvelope(wireBytes);

        var typedFault = (Fault<ExplicitOrderCommand>)serializer.DeserializePayload(decodedEnvelope.Payload, typeof(Fault<ExplicitOrderCommand>));
        var catchAllFault = (Fault)serializer.DeserializePayload(decodedEnvelope.Payload, typeof(Fault));

        Assert.AreEqual("urn:fault:urn:acme:orders:explicit-order:v2", decodedEnvelope.MessageType);
        Assert.AreEqual(faultId, typedFault.FaultId);
        Assert.AreEqual(faultedMessageId, typedFault.FaultedMessageId);
        Assert.AreEqual(originalTimestamp, typedFault.Timestamp);
        Assert.AreEqual("ORD-123", typedFault.Message.OrderId);
        Assert.HasCount(1, typedFault.Exceptions);
        Assert.IsNull(typedFault.Exceptions[0].StackTrace);
        Assert.AreEqual("orders", typedFault.Host.EndpointName);

        Assert.AreEqual(faultId, catchAllFault.FaultId);
        Assert.AreEqual(faultedMessageId, catchAllFault.FaultedMessageId);
        Assert.AreEqual(originalTimestamp, catchAllFault.Timestamp);
        Assert.HasCount(1, catchAllFault.Exceptions);
        Assert.AreEqual("orders-worker", catchAllFault.Host.ApplicationName);
    }

    [TestMethod]
    public void ObserverInterfaces_DefaultNoOpImplementations_CompleteSynchronously()
    {
        IBusObserver busObserver = new NoOpBusObserver();
        IReceiveObserver receiveObserver = new NoOpReceiveObserver();
        IConsumeObserver consumeObserver = new NoOpConsumeObserver();
        ISendObserver sendObserver = new NoOpSendObserver();
        IPublishObserver publishObserver = new NoOpPublishObserver();

        var bus = new StubBus();
        var error = new InvalidOperationException("boom");
        var receiveContext = new ReceiveContext
        {
            EndpointName = "orders",
            BrokerInfo = new ServiceBrokerReceiveInfo(
                "d1",
                Guid.CreateVersion7(),
                Guid.CreateVersion7(),
                1,
                "svc://orders",
                "contract://orders",
                0,
                0,
                DateTimeOffset.UtcNow.AddMinutes(1)),
            Body = ReadOnlyMemory<byte>.Empty,
            ReceivedAt = DateTimeOffset.UtcNow,
        };
        var consumeContext = new StubConsumeContext(new SubmitOrder("ORD-1"), receiveContext.BrokerInfo);
        var sendContext = new SendContext<SubmitOrder>(new SubmitOrder("ORD-1"))
        {
            DestinationEndpoint = "orders",
        };
        var publishContext = new PublishContext<SubmitOrder>(new SubmitOrder("ORD-1"));

        Assert.AreEqual("orders", sendContext.DestinationEndpoint);
        Assert.IsTrue(busObserver.PreStartAsync(bus).IsCompletedSuccessfully);
        Assert.IsTrue(busObserver.PostStartAsync(bus).IsCompletedSuccessfully);
        Assert.IsTrue(busObserver.StartFaultedAsync(bus, error).IsCompletedSuccessfully);
        Assert.IsTrue(busObserver.PreStopAsync(bus).IsCompletedSuccessfully);
        Assert.IsTrue(busObserver.PostStopAsync(bus).IsCompletedSuccessfully);
        Assert.IsTrue(busObserver.StopFaultedAsync(bus, error).IsCompletedSuccessfully);

        Assert.IsTrue(receiveObserver.PreReceiveAsync(receiveContext).IsCompletedSuccessfully);
        Assert.IsTrue(receiveObserver.PostReceiveAsync(receiveContext).IsCompletedSuccessfully);
        Assert.IsTrue(receiveObserver.ReceiveFaultAsync(receiveContext, error).IsCompletedSuccessfully);

        Assert.IsTrue(consumeObserver.PreConsumeAsync(consumeContext).IsCompletedSuccessfully);
        Assert.IsTrue(consumeObserver.PostConsumeAsync(consumeContext).IsCompletedSuccessfully);
        Assert.IsTrue(consumeObserver.ConsumeFaultAsync(consumeContext, error).IsCompletedSuccessfully);

        Assert.IsTrue(sendObserver.PreSendAsync(sendContext).IsCompletedSuccessfully);
        Assert.IsTrue(sendObserver.PostSendAsync(sendContext).IsCompletedSuccessfully);
        Assert.IsTrue(sendObserver.SendFaultAsync(sendContext, error).IsCompletedSuccessfully);

        Assert.IsTrue(publishObserver.PrePublishAsync(publishContext).IsCompletedSuccessfully);
        Assert.IsTrue(publishObserver.PostPublishAsync(publishContext).IsCompletedSuccessfully);
        Assert.IsTrue(publishObserver.PublishFaultAsync(publishContext, error).IsCompletedSuccessfully);
    }

    [TestMethod]
    public void DiagnosticsConstantsAndMetrics_AcceptObserverKindsAndFaultPublishing()
    {
        Assert.AreEqual("servicebroker.observer.kind", ServiceBrokerDiagnostics.Tags.ServiceBrokerObserverKind);
        Assert.AreEqual("bus", ServiceBrokerDiagnostics.ObserverKinds.Bus);
        Assert.AreEqual("receive", ServiceBrokerDiagnostics.ObserverKinds.Receive);
        Assert.AreEqual("consume", ServiceBrokerDiagnostics.ObserverKinds.Consume);
        Assert.AreEqual("send", ServiceBrokerDiagnostics.ObserverKinds.Send);
        Assert.AreEqual("publish", ServiceBrokerDiagnostics.ObserverKinds.Publish);

        ServiceBrokerMetrics.RecordFaultPublished("orders", ServiceBrokerDiagnostics.Components.Client);
        ServiceBrokerMetrics.RecordObserverError(ServiceBrokerDiagnostics.ObserverKinds.Consume);
    }

    private sealed record SubmitOrder(string OrderId);

    [MessageType("urn:acme:orders:explicit-order:v2")]
    private sealed record ExplicitOrderCommand(string OrderId);

    [MessageType("urn:fault:urn:message:spoof:fake:v1")]
    private sealed record SpoofedFaultPrefixMessage(string Id);

    [MessageType(Fault.MessageTypeUrn)]
    private sealed record SpoofedCatchAllFaultMessage(string Id);

    [MessageType("urn:message:orders:order-event:v1")]
    private interface IOrderEvent
    {
        string OrderId { get; }
    }

    [MessageType("urn:message:orders:order-event-base:v1")]
    private abstract record OrderEventBase(string OrderId) : IOrderEvent;

    [MessageType("urn:message:orders:gold-order-placed:v1")]
    private sealed record GoldOrderPlaced(string OrderId, string Tier) : OrderEventBase(OrderId);

    private sealed class CustomTestFormatter : IMessageTypeNameFormatter
    {
        public string FormatMessageType(Type messageType) =>
            messageType == typeof(SubmitOrder)
                ? "urn:custom:submit-order:v3"
                : new DefaultMessageTypeNameFormatter().FormatMessageType(messageType);
    }

    private sealed class SpoofingFormatter : IMessageTypeNameFormatter
    {
        public string FormatMessageType(Type messageType) => "urn:fault:urn:message:spoofed:item:v1";
    }

    private sealed class NoOpBusObserver : IBusObserver;

    private sealed class NoOpReceiveObserver : IReceiveObserver;

    private sealed class NoOpConsumeObserver : IConsumeObserver;

    private sealed class NoOpSendObserver : ISendObserver;

    private sealed class NoOpPublishObserver : IPublishObserver;

    private sealed class StubBus : IBus
    {
        public IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null)
            where TRequest : class => throw new NotSupportedException();

        public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
            where TMessage : class => Task.CompletedTask;

        public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default)
            where TMessage : class => Task.CompletedTask;

        public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default)
            where TMessage : class => Task.CompletedTask;

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(TimeSpan delay, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public IDisposable ConnectBusObserver(IBusObserver observer) => NoOpDisposable.Instance;

        public IDisposable ConnectReceiveObserver(IReceiveObserver observer) => NoOpDisposable.Instance;

        public IDisposable ConnectConsumeObserver(IConsumeObserver observer) => NoOpDisposable.Instance;

        public IDisposable ConnectSendObserver(ISendObserver observer) => NoOpDisposable.Instance;

        public IDisposable ConnectPublishObserver(IPublishObserver observer) => NoOpDisposable.Instance;
    }

    private sealed class NoOpDisposable : IDisposable
    {
        public static readonly NoOpDisposable Instance = new();

        public void Dispose()
        {
        }
    }

    private sealed class StubConsumeContext(SubmitOrder message, ServiceBrokerReceiveInfo brokerInfo) : ConsumeContext<SubmitOrder>
    {
        public SubmitOrder Message { get; } = message;

        public Guid MessageId { get; } = Guid.CreateVersion7();

        public string MessageType => "urn:message:orders:submit-order:v1";

        public IReadOnlyList<string> MessageTypes { get; } = ["urn:message:orders:submit-order:v1"];

        public int SchemaVersion => 1;

        public Guid? CorrelationId => MessageId;

        public Guid? CausationId => null;

        public Guid? ConversationId => null;

        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;

        public DateTimeOffset? ExpiresAt => null;

        public string SourceService => "orders-api";

        public string DestinationService => "svc://orders";

        public string? ResponseService => null;

        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        public CancellationToken CancellationToken => CancellationToken.None;

        public ServiceBrokerReceiveInfo BrokerInfo { get; } = brokerInfo;

        public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default)
            where TResponse : class => Task.CompletedTask;

        public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default)
            where TResponse : class => Task.CompletedTask;

        public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
            where TMessage : class => Task.CompletedTask;

        public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default)
            where TMessage : class => Task.CompletedTask;

        public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default)
            where TMessage : class => Task.CompletedTask;

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(TimeSpan delay, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default)
            where TMessage : class => throw new NotSupportedException();

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);
    }
}
