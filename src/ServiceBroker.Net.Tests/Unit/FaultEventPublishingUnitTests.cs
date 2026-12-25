using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;
using ServiceBroker.Net.Testing.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 3 Feature #09 client-side atomic <c>Fault&lt;T&gt;</c> publishing,
/// configuration precedence, polymorphic projection, 5-layer fault-of-fault suppression,
/// redaction/exception flattening, non-emission rules, size fallback, and <see cref="InMemoryTestHarness"/> parity.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class FaultEventPublishingUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task PublishFaults_DefaultFalse_EmitsNoFaultEvents()
    {
        var faultReceived = new TaskCompletionSource<Fault<SubmitOrderCommand>>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using ServiceProvider provider = CreateHarnessProvider(cfg =>
        {
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(d => d.None());
                ep.ConfigureConsumer<AlwaysFailOrderConsumer>();
            });
            cfg.ReceiveEndpoint("fault-alerts", ep =>
            {
                ep.ConfigureConsumer<SubmitOrderFaultConsumer>();
            });
        }, extraServices: s => s.AddSingleton(faultReceived));
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        await harness.StartAsync(TestContext.CancellationToken);
        ISendEndpoint ordersEndpoint = await harness.Bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        await ordersEndpoint.SendAsync(new SubmitOrderCommand("ord-default-off", 10m), TestContext.CancellationToken);

        Assert.IsTrue(await harness.DeadLettered.AnyAsync(r => r.EndpointName == "orders", TestContext.CancellationToken));
        Assert.IsFalse(await harness.Published.AnyAsync<Fault<SubmitOrderCommand>>(cancellationToken: TestContext.CancellationToken));
        Assert.IsFalse(await harness.Published.AnyAsync<Fault>(cancellationToken: TestContext.CancellationToken));
    }

    [TestMethod]
    public void PublishFaults_PrecedenceMatrix_GlobalConsumerDefinitionAndEndpointOverrides()
    {
        var registry = new MessageTypeRegistry();
        var formatter = new KebabCaseEndpointNameFormatter();

        // 1. Default global=false, no override -> false
        ClientConfigurationSnapshot snap1 = BuildSnapshot(registry, formatter, cfg =>
        {
            cfg.ReceiveEndpoint("ep-default", ep => ep.ConfigureConsumer<OrderConsumerA>());
        });
        Assert.IsFalse(snap1.Options.PublishFaults);
        Assert.IsFalse(snap1.Endpoints.Single().PublishFaults);

        // 2. Global=true, no override -> true
        ClientConfigurationSnapshot snap2 = BuildSnapshot(registry, formatter, cfg =>
        {
            cfg.UseBrokerService(o => o.PublishFaults = true);
            cfg.ReceiveEndpoint("ep-global-on", ep => ep.ConfigureConsumer<OrderConsumerA>());
        });
        Assert.IsTrue(snap2.Endpoints.Single().PublishFaults);

        // 3. Global=false, ConsumerDefinition.PublishFaults=true, ReceiveEndpoint sets ConcurrencyLimit only -> true (not clobbered!)
        ClientConfigurationSnapshot snap3 = BuildSnapshot(new MessageTypeRegistry(), formatter, cfg =>
        {
            cfg.AddConsumer<OrderConsumerB, FaultOnConsumerDefinition>();
            cfg.ReceiveEndpoint("ep-def-on", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<OrderConsumerB>();
            });
            cfg.ConfigureEndpoints();
        });
        ClientEndpointRegistration ep3 = snap3.Endpoints.Single(e => e.EndpointName == "ep-def-on");
        Assert.AreEqual(4, ep3.ConcurrencyLimit);
        Assert.IsTrue(ep3.PublishFaults);

        // 4. Global=true, ConsumerDefinition.PublishFaults=true, explicit ReceiveEndpoint.PublishFaults=false -> false
        ClientConfigurationSnapshot snap4 = BuildSnapshot(new MessageTypeRegistry(), formatter, cfg =>
        {
            cfg.UseBrokerService(o => o.PublishFaults = true);
            cfg.AddConsumer<OrderConsumerB, FaultOnConsumerDefinition>();
            cfg.ReceiveEndpoint("ep-explicit-off", ep =>
            {
                ep.PublishFaults = false;
                ep.ConfigureConsumer<OrderConsumerB>();
            });
            cfg.ConfigureEndpoints();
        });
        Assert.IsFalse(snap4.Endpoints.Single(e => e.EndpointName == "ep-explicit-off").PublishFaults);

        // 5. Global=false, ConsumerDefinition.PublishFaults=false, explicit ReceiveEndpoint.PublishFaults=true -> true
        ClientConfigurationSnapshot snap5 = BuildSnapshot(new MessageTypeRegistry(), formatter, cfg =>
        {
            cfg.AddConsumer<OrderConsumerC, FaultOffConsumerDefinition>();
            cfg.ReceiveEndpoint("ep-explicit-on", ep =>
            {
                ep.PublishFaults = true;
                ep.ConfigureConsumer<OrderConsumerC>();
            });
            cfg.ConfigureEndpoints();
        });
        Assert.IsTrue(snap5.Endpoints.Single(e => e.EndpointName == "ep-explicit-on").PublishFaults);
    }

    [TestMethod]
    public async Task PublishFaults_Enabled_DeliversToTypedCatchAllAndPolymorphicConsumersWithPropagatedMetadata()
    {
        var typedTcs = new TaskCompletionSource<ConsumeContext<Fault<OrderSubmittedEvent>>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var catchAllTcs = new TaskCompletionSource<ConsumeContext<Fault>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var polyTcs = new TaskCompletionSource<ConsumeContext<Fault<IOrderDomainEvent>>>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using ServiceProvider provider = CreateHarnessProvider(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "orders-worker";
                o.PublishFaults = true;
            });
            cfg.AddMessageType<OrderSubmittedEvent>();
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(d => d.None());
                ep.ConfigureConsumer<AlwaysFailOrderEventConsumer>();
            });
            cfg.ReceiveEndpoint("typed-faults", ep => ep.ConfigureConsumer<TypedOrderEventFaultConsumer>());
            cfg.ReceiveEndpoint("catchall-faults", ep => ep.ConfigureConsumer<CatchAllFaultConsumer>());
            cfg.ReceiveEndpoint("poly-faults", ep => ep.ConfigureConsumer<PolymorphicOrderEventFaultConsumer>());
        }, extraServices: s =>
        {
            s.AddSingleton(typedTcs);
            s.AddSingleton(catchAllTcs);
            s.AddSingleton(polyTcs);
        });
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        await harness.StartAsync(TestContext.CancellationToken);

        Guid originalMessageId = Guid.CreateVersion7();
        Guid correlationId = Guid.CreateVersion7();
        Guid conversationId = Guid.CreateVersion7();
        var orderEvent = new OrderSubmittedEvent("ord-42", 199.95m);

        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == ServiceBrokerDiagnostics.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);

        await harness.Bus.PublishAsync(
            orderEvent,
            ctx =>
            {
                ctx.MessageId = originalMessageId;
                ctx.CorrelationId = correlationId;
                ctx.ConversationId = conversationId;
                ctx.PartitionKey = "tenant-a";
            },
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await harness.DeadLettered.AnyAsync(r => r.EndpointName == "orders", TestContext.CancellationToken));
        Assert.IsTrue(await harness.Published.AnyAsync<Fault<OrderSubmittedEvent>>(cancellationToken: TestContext.CancellationToken));
        Assert.IsTrue(await harness.Published.AnyAsync<Fault>(cancellationToken: TestContext.CancellationToken));

        ConsumeContext<Fault<OrderSubmittedEvent>> typed = await typedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        ConsumeContext<Fault> catchAll = await catchAllTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        ConsumeContext<Fault<IOrderDomainEvent>> poly = await polyTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        Assert.AreEqual(originalMessageId, typed.Message.FaultedMessageId);
        Assert.AreEqual("ord-42", typed.Message.Message.OrderId);
        Assert.AreEqual("orders", typed.Message.Host.EndpointName);
        Assert.AreEqual("orders-worker", typed.Message.Host.ApplicationName);
        Assert.AreEqual(correlationId, typed.CorrelationId);
        Assert.AreEqual(originalMessageId, typed.CausationId);
        Assert.AreEqual(conversationId, typed.ConversationId);
        Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Fault, typed.Headers[ServiceBrokerHeaders.MessageKind]);
        Assert.AreEqual(originalMessageId.ToString("D"), typed.Headers[ServiceBrokerHeaders.OriginalMessageId]);
        Assert.AreEqual("orders", typed.Headers[ServiceBrokerHeaders.OriginalEndpoint]);
        Assert.AreEqual("tenant-a", typed.Headers[ServiceBrokerHeaders.PartitionKey]);
        Assert.IsTrue(typed.Headers.ContainsKey(ServiceBrokerHeaders.TraceParent));

        Assert.AreEqual(typed.Message.FaultId, catchAll.Message.FaultId);
        Assert.AreEqual(originalMessageId, catchAll.Message.FaultedMessageId);

        Assert.AreEqual(typed.Message.FaultId, poly.Message.FaultId);
        Assert.AreEqual("ord-42", poly.Message.Message.OrderId);
        Assert.IsInstanceOfType<OrderSubmittedEvent>(poly.Message.Message);
    }

    [TestMethod]
    public void PolymorphicPayloadDeserializer_ProjectsFaultConcreteToFaultBase_WithOnlyConcreteRegistered()
    {
        var registry = new MessageTypeRegistry();
        RegisteredMessageType concreteReg = registry.Register<OrderSubmittedEvent>();
        var serializer = new SystemTextJsonMessageSerializer();
        DateTimeOffset now = DateTimeOffset.UtcNow;

        var concreteFault = new Fault<OrderSubmittedEvent>
        {
            FaultId = Guid.CreateVersion7(),
            FaultedMessageId = Guid.CreateVersion7(),
            Timestamp = now,
            FaultedMessageTypes = concreteReg.MessageTypes,
            Exceptions = [new FaultExceptionInfo(typeof(InvalidOperationException).FullName!, "boom")],
            Host = new FaultHostInfo("host", "app", "inst", "orders"),
            Message = new OrderSubmittedEvent("ord-proj", 5m),
        };

        string faultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(concreteReg.PrimaryUrn);
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = concreteFault.FaultId,
            MessageType = faultUrn,
            MessageTypes = [faultUrn, Fault.MessageTypeUrn],
            SentAt = now,
            SourceService = "app",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(concreteFault, typeof(Fault<OrderSubmittedEvent>)),
        };

        // Fault<OrderSubmittedEvent> is NOT registered, only OrderSubmittedEvent is registered.
        Fault<IOrderDomainEvent> projected = PolymorphicPayloadDeserializer.Deserialize<Fault<IOrderDomainEvent>>(
            envelope,
            registry,
            serializer);

        Assert.AreEqual(concreteFault.FaultId, projected.FaultId);
        Assert.AreEqual("ord-proj", projected.Message.OrderId);
        Assert.IsInstanceOfType<OrderSubmittedEvent>(projected.Message);
    }

    [TestMethod]
    public void PolymorphicPayloadDeserializer_ProjectsTruncatedFaultConcreteToFaultBase_ViaFaultedMessageTypesFallback()
    {
        var registry = new MessageTypeRegistry();
        RegisteredMessageType concreteReg = registry.Register<OrderSubmittedEvent>();
        var serializer = new SystemTextJsonMessageSerializer();
        DateTimeOffset now = DateTimeOffset.UtcNow;

        string longUrn = $"urn:message:orders:{new string('x', 233)}:v1";
        string truncatedFaultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(longUrn);
        Assert.AreEqual(DefaultMessageTypeNameFormatter.MaxUrnLength, truncatedFaultUrn.Length);

        var concreteFault = new Fault<OrderSubmittedEvent>
        {
            FaultId = Guid.CreateVersion7(),
            FaultedMessageId = Guid.CreateVersion7(),
            Timestamp = now,
            FaultedMessageTypes = [longUrn, concreteReg.PrimaryUrn],
            Exceptions = [new FaultExceptionInfo(typeof(InvalidOperationException).FullName!, "boom")],
            Host = new FaultHostInfo("host", "app", "inst", "orders"),
            Message = new OrderSubmittedEvent("ord-trunc", 7m),
        };

        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = concreteFault.FaultId,
            MessageType = truncatedFaultUrn,
            MessageTypes = [truncatedFaultUrn, Fault.MessageTypeUrn],
            SentAt = now,
            SourceService = "app",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(concreteFault, typeof(Fault<OrderSubmittedEvent>)),
        };

        Fault<IOrderDomainEvent> projected = PolymorphicPayloadDeserializer.Deserialize<Fault<IOrderDomainEvent>>(
            envelope,
            registry,
            serializer);

        Assert.AreEqual(concreteFault.FaultId, projected.FaultId);
        Assert.AreEqual("ord-trunc", projected.Message.OrderId);
        Assert.IsInstanceOfType<OrderSubmittedEvent>(projected.Message);
    }

    [TestMethod]
    public async Task InMemoryBrokerState_SettleDeliveryAsync_RejectsSpoofedFaultEnvelopeMessageType()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var clientOptions = new ServiceBrokerClientOptions { ApplicationName = "in-mem-test" };
        await using var state = new InMemoryBrokerState(
            new TestHarnessOptions(),
            clientOptions,
            serializer,
            TimeProvider.System,
            new NoOpInMemoryBrokerObserver());

        var endpoint = new ClientEndpointRegistration(
            "orders",
            1,
            1,
            TimeSpan.FromSeconds(30),
            true,
            3,
            UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy.Discard,
            [new ConsumerMessageBinding(typeof(AlwaysFailOrderConsumer), typeof(SubmitOrderCommand), "urn:message:orders:submit-order:v1")],
            [],
            RetryPolicyDefinition.Disabled,
            RetryPolicyDefinition.Disabled,
            PublishFaults: true);

        await using InMemoryConsumeStream stream = state.OpenConsumeStream(endpoint);

        var originalEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:submit-order:v1",
            MessageTypes = ["urn:message:orders:submit-order:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders-api",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new SubmitOrderCommand("o-1", 10m), typeof(SubmitOrderCommand)),
        };
        await state.InjectRawEnvelopeAsync("orders", serializer.SerializeEnvelope(originalEnvelope), cancellationToken: TestContext.CancellationToken);

        ConsumeServerEvent? delivered = null;
        await foreach (ConsumeServerEvent ev in stream.ReadEventsAsync(TestContext.CancellationToken))
        {
            delivered = ev;
            break;
        }

        Assert.IsNotNull(delivered?.Delivery);

        // Spoof faultEnvelope.MessageType while keeping item.MessageTypes and faultEnvelope.MessageTypes restricted to Fault.MessageTypeUrn / empty.
        var spoofedFaultEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = DefaultMessageTypeNameFormatter.FormatFaultUrn("urn:message:billing:charge-card:v1"),
            MessageTypes = [],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders-worker",
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
            },
            Payload = serializer.SerializePayload(new { FaultId = Guid.CreateVersion7() }, typeof(object)),
        };

        var spoofedItem = new OutgoingTransportMessage(
            EndpointName: string.Empty,
            PartitionKey: null,
            MessageTypes: [Fault.MessageTypeUrn],
            EnvelopeJsonUtf8: serializer.SerializeEnvelope(spoofedFaultEnvelope));

        DeliverySettlementRequest nack = DeliverySettlementRequest.DeadLetter(
            delivered.Delivery.DeliveryId,
            DeadLetterReason.NonRetryableException,
            typeof(InvalidOperationException).FullName,
            "boom",
            faultPublishes: [spoofedItem]);

        InvalidOperationException ex = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => state.SettleDeliveryAsync("orders", nack, TestContext.CancellationToken));
        Assert.Contains("urn:fault:urn:message:billing:charge-card:v1", ex.Message, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task FaultEventFactory_SuppressesFaultOfFault_AcrossClrTypeUrnAndHeaderLayers()
    {
        var logger = new CapturingLogger<FaultEventFactory>();
        var factory = CreateFactory(includeStackTrace: false, maxMessageSizeBytes: 1024 * 1024, logger: logger);
        var serializer = new SystemTextJsonMessageSerializer();
        var now = DateTimeOffset.UtcNow;

        // Layer 2: CLR type is Fault / Fault<T>
        var faultObj = new Fault
        {
            FaultId = Guid.CreateVersion7(),
            Timestamp = now,
            Exceptions = [new FaultExceptionInfo("Ex", "m")],
            Host = new FaultHostInfo("h", "a", "i", "ep"),
        };
        var normalEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:submit:v1",
            MessageTypes = ["urn:message:orders:submit:v1"],
            SentAt = now,
            SourceService = "src",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new SubmitOrderCommand("1", 1m), typeof(SubmitOrderCommand)),
        };
        Assert.IsNull(await factory.TryCreateFaultPublishesAsync("ep", normalEnvelope, faultObj, typeof(Fault), new InvalidOperationException("boom"), TestContext.CancellationToken));

        // Layer 3: Wire URN is a fault URN (even with non-fault CLR payload)
        string faultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn("urn:message:orders:submit:v1");
        MessageEnvelope urnFaultEnvelope = normalEnvelope with
        {
            MessageType = faultUrn,
            MessageTypes = [faultUrn, Fault.MessageTypeUrn],
        };
        Assert.IsNull(await factory.TryCreateFaultPublishesAsync("ep", urnFaultEnvelope, new SubmitOrderCommand("1", 1m), typeof(SubmitOrderCommand), new InvalidOperationException("boom"), TestContext.CancellationToken));

        // Layer 4: sb-message-kind="fault" header
        MessageEnvelope headerFaultEnvelope = normalEnvelope with
        {
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
            },
        };
        Assert.IsNull(await factory.TryCreateFaultPublishesAsync("ep", headerFaultEnvelope, new SubmitOrderCommand("1", 1m), typeof(SubmitOrderCommand), new InvalidOperationException("boom"), TestContext.CancellationToken));

        Assert.AreEqual(3, logger.Entries.Count(e => e.EventId.Id == ClientLogEventIds.FaultOfFaultSuppressed));
    }

    [TestMethod]
    public async Task FaultEventFactory_RedactsSecretsTruncatesMessageControlsStackTraceAndFlattensDepth16()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var now = DateTimeOffset.UtcNow;
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:submit:v1",
            MessageTypes = ["urn:message:orders:submit:v1"],
            SentAt = now,
            SourceService = "src",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new SubmitOrderCommand("1", 1m), typeof(SubmitOrderCommand)),
        };

        // Build 20-deep chain containing an AggregateException near the root.
        Exception deep = new InvalidOperationException("depth-19");
        for (int i = 18; i >= 2; i--)
        {
            deep = new InvalidOperationException($"depth-{i}", deep);
        }

        Exception root = new AggregateException(
            "Password=SuperSecretValue123; " + new string('X', 3000),
            deep,
            new ArgumentException("sibling-error"));

        // Default: IncludeStackTraceInDeadLetters = false -> StackTrace must be null
        FaultEventFactory noStackFactory = CreateFactory(includeStackTrace: false, maxMessageSizeBytes: 1024 * 1024);
        IReadOnlyList<OutgoingTransportMessage>? noStackResult = await noStackFactory.TryCreateFaultPublishesAsync(
            "orders",
            envelope,
            new SubmitOrderCommand("1", 1m),
            typeof(SubmitOrderCommand),
            ThrowAndCapture(root),
            TestContext.CancellationToken);
        Assert.IsNotNull(noStackResult);

        MessageEnvelope noStackEnv = serializer.DeserializeEnvelope(noStackResult[0].EnvelopeJsonUtf8);
        var noStackFault = (Fault<SubmitOrderCommand>)serializer.DeserializePayload(noStackEnv.Payload, typeof(Fault<SubmitOrderCommand>));
        Assert.IsNull(noStackFault.Exceptions[0].StackTrace);
        Assert.AreEqual(FaultMetadata.MaxFaultMessageLength, noStackFault.Exceptions[0].Message.Length);
        Assert.DoesNotContain("SuperSecretValue123", noStackFault.Exceptions[0].Message, StringComparison.Ordinal);
        Assert.Contains(SensitiveDataRedactor.RedactedPlaceholder, noStackFault.Exceptions[0].Message, StringComparison.Ordinal);
        Assert.IsTrue(noStackFault.Exceptions.Any(e => e.Message == "sibling-error"));
        Assert.IsFalse(noStackFault.Exceptions.Any(e => e.Message == "depth-19"));
        Assert.AreEqual(17, noStackFault.Exceptions.Count); // 16-depth linear branch + 1 sibling at depth 1

        // Enabled: IncludeStackTraceInDeadLetters = true -> StackTrace populated and secret-scrubbed
        FaultEventFactory withStackFactory = CreateFactory(includeStackTrace: true, maxMessageSizeBytes: 1024 * 1024);
        IReadOnlyList<OutgoingTransportMessage>? withStackResult = await withStackFactory.TryCreateFaultPublishesAsync(
            "orders",
            envelope,
            new SubmitOrderCommand("1", 1m),
            typeof(SubmitOrderCommand),
            ThrowAndCapture(new InvalidOperationException("token=MySecretToken999")),
            TestContext.CancellationToken);
        Assert.IsNotNull(withStackResult);

        MessageEnvelope withStackEnv = serializer.DeserializeEnvelope(withStackResult[0].EnvelopeJsonUtf8);
        var withStackFault = (Fault<SubmitOrderCommand>)serializer.DeserializePayload(withStackEnv.Payload, typeof(Fault<SubmitOrderCommand>));
        Assert.IsNotNull(withStackFault.Exceptions[0].StackTrace);
        Assert.DoesNotContain("MySecretToken999", withStackFault.Exceptions[0].StackTrace!, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task FaultEventFactory_MessageTooLarge_LogsEvent6002FiresPublishFaultObserverAndReturnsNull()
    {
        var logger = new CapturingLogger<FaultEventFactory>();
        var observer = new RecordingPublishObserver();
        var services = new ServiceCollection();
        services.AddSingleton<IPublishObserver>(observer);
        await using ServiceProvider sp = services.BuildServiceProvider();
        var hub = new BrokerObserverHub(sp, new BrokerObserverRegistry(), NullLogger<BrokerObserverHub>.Instance);

        var options = new ServiceBrokerClientOptions
        {
            ApplicationName = "test-app",
            MaxMessageSizeBytes = 256,
            PublishFaults = true,
        };
        var snapshot = new ClientConfigurationSnapshot(options, [], [], [], [], new Dictionary<Type, RequestClientRegistration>());
        var registry = new MessageTypeRegistry();
        var serializer = new SystemTextJsonMessageSerializer(maxMessageSizeBytes: 256);
        var factory = new FaultEventFactory(snapshot, registry, serializer, logger, TimeProvider.System, hub);

        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:submit:v1",
            MessageTypes = ["urn:message:orders:submit:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "src",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new SubmitOrderCommand(new string('A', 100), 1m), typeof(SubmitOrderCommand)),
        };

        IReadOnlyList<OutgoingTransportMessage>? result = await factory.TryCreateFaultPublishesAsync(
            "orders",
            envelope,
            new SubmitOrderCommand(new string('A', 100), 1m),
            typeof(SubmitOrderCommand),
            new InvalidOperationException("too big"),
            TestContext.CancellationToken);

        Assert.IsNull(result);
        Assert.IsTrue(logger.Entries.Any(e => e.EventId.Id == ClientLogEventIds.FaultEventBuildFailed));
        Assert.AreEqual(1, observer.PreCount);
        Assert.AreEqual(0, observer.PostCount);
        Assert.AreEqual(1, observer.FaultCount);
        Assert.IsInstanceOfType<MessageTooLargeException>(observer.LastException);
    }

    [TestMethod]
    public async Task PublishFaults_NonEmissionForDeserializationExpiredUnhandledRpcAndDelayedRedelivery()
    {
        await using ServiceProvider provider = CreateHarnessProvider(cfg =>
        {
            cfg.UseBrokerService(o => o.PublishFaults = true);
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.ExpiredMessagePolicy = ExpiredMessagePolicy.MoveToDeadLetter;
                ep.UnhandledMessagePolicy = UnhandledMessagePolicy.MoveToDeadLetter;
                ep.ConfigureConsumer<SubmitOrderRpcOrRetryConsumer>();
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(30)));
            });
            cfg.ReceiveEndpoint("rpc-orders", ep =>
            {
                ep.ConfigureConsumer<AlwaysFailRpcConsumer>();
            });
        });
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        await harness.StartAsync(TestContext.CancellationToken);
        ISendEndpoint ordersEndpoint = await harness.Bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);

        // 1. Envelope deserialization failure
        await harness.InjectRawEnvelopeAsync("orders", Encoding.UTF8.GetBytes("{not-json"), cancellationToken: TestContext.CancellationToken);

        // 2. Expired message
        await ordersEndpoint.SendAsync(
            new SubmitOrderCommand("expired", 1m),
            ctx => ctx.TimeToLive = TimeSpan.FromMilliseconds(-10),
            TestContext.CancellationToken);

        // 3. Unhandled message
        await ordersEndpoint.SendAsync(new UnhandledCommand("u-1"), TestContext.CancellationToken);

        // 4. RPC RequestFault
        IRequestClient<PingRequest> rpcClient = harness.CreateRequestClient<PingRequest>("rpc-orders");
        await Assert.ThrowsExactlyAsync<RequestFaultException>(
            () => rpcClient.GetResponseAsync<PingResponse>(new PingRequest("p-1"), TestContext.CancellationToken));

        // 5. Delayed redelivery (non-terminal)
        await ordersEndpoint.SendAsync(new SubmitOrderCommand("retry-later", 1m), TestContext.CancellationToken);

        Assert.IsFalse(await harness.Published.AnyAsync<Fault<SubmitOrderCommand>>(cancellationToken: TestContext.CancellationToken));
        Assert.IsFalse(await harness.Published.AnyAsync<Fault>(cancellationToken: TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task DeliveryExecutionCoordinator_LogsEvent6001AndRecordsMetricOnFaultPublish()
    {
        long observedCount = 0;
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
            string? endpoint = null;
            string? component = null;
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName)
                {
                    endpoint = tag.Value as string;
                }
                else if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent)
                {
                    component = tag.Value as string;
                }
            }

            if (endpoint == "orders-metric-ep" && component == ServiceBrokerDiagnostics.Components.Client)
            {
                Interlocked.Add(ref observedCount, measurement);
            }
        });
        listener.Start();

        var logger = new CapturingLogger<DeliveryExecutionCoordinator>();
        var services = new ServiceCollection();
        services.AddScoped<AlwaysFailOrderConsumer>();
        await using ServiceProvider sp = services.BuildServiceProvider();
        var options = new ServiceBrokerClientOptions { ApplicationName = "coord-test", PublishFaults = true };
        var registry = new MessageTypeRegistry();
        RegisteredMessageType orderReg = registry.Register<SubmitOrderCommand>();
        var endpoint = new ClientEndpointRegistration(
            "orders-metric-ep",
            1,
            1,
            TimeSpan.FromSeconds(5),
            true,
            3,
            UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy.Discard,
            [new ConsumerMessageBinding(typeof(AlwaysFailOrderConsumer), typeof(SubmitOrderCommand), orderReg.PrimaryUrn)],
            [],
            RetryPolicyDefinition.Disabled,
            RetryPolicyDefinition.Disabled,
            PublishFaults: true);

        var snapshot = new ClientConfigurationSnapshot(options, [endpoint], [], [], [], new Dictionary<Type, RequestClientRegistration>());
        var serializer = new SystemTextJsonMessageSerializer();
        var dispatcher = new MessageDispatcher(
            sp.GetRequiredService<IServiceScopeFactory>(),
            snapshot,
            registry,
            serializer,
            new MessageUpcasterPipeline([]),
            NullLogger<MessageDispatcher>.Instance);
        var coordinator = new DeliveryExecutionCoordinator(dispatcher, new DeliveryLeaseHeartbeater(TimeProvider.System), TimeSpan.Zero, logger);
        var stream = new NoOpConsumeStream();
        var tracker = new StreamDeliveryTracker();
        MessageEnvelope env = serializer.CreateEnvelope(new SubmitOrderCommand("m-1", 42m), registry, "sender");
        var delivery = new ReceivedClientDelivery(
            "del-1",
            serializer.SerializeEnvelope(env),
            new ServiceBrokerReceiveInfo("del-1", Guid.CreateVersion7(), Guid.CreateVersion7(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        await coordinator.ExecuteDeliveryAsync(endpoint, stream, tracker, delivery, CancellationToken.None, CancellationToken.None);

        Assert.IsNotNull(stream.LastSettlement);
        Assert.AreEqual(ClientNackAction.DeadLetter, stream.LastSettlement.NackAction);
        Assert.IsNotNull(stream.LastSettlement.FaultPublishes);
        Assert.HasCount(1, stream.LastSettlement.FaultPublishes);
        Assert.IsTrue(logger.Entries.Any(e => e.EventId.Id == ClientLogEventIds.FaultEventPublished));
        Assert.AreEqual(1, Interlocked.Read(ref observedCount));
    }

    private static Exception ThrowAndCapture(Exception exception)
    {
        try
        {
            throw exception;
        }
        catch (Exception captured)
        {
            return captured;
        }
    }

    private static FaultEventFactory CreateFactory(
        bool includeStackTrace,
        int maxMessageSizeBytes,
        ILogger<FaultEventFactory>? logger = null)
    {
        var options = new ServiceBrokerClientOptions
        {
            ApplicationName = "test-app",
            IncludeStackTraceInDeadLetters = includeStackTrace,
            MaxMessageSizeBytes = maxMessageSizeBytes,
            PublishFaults = true,
        };
        var snapshot = new ClientConfigurationSnapshot(options, [], [], [], [], new Dictionary<Type, RequestClientRegistration>());
        return new FaultEventFactory(
            snapshot,
            new MessageTypeRegistry(),
            new SystemTextJsonMessageSerializer(maxMessageSizeBytes: maxMessageSizeBytes),
            logger ?? NullLogger<FaultEventFactory>.Instance);
    }

    private static ClientConfigurationSnapshot BuildSnapshot(
        MessageTypeRegistry registry,
        IEndpointNameFormatter formatter,
        Action<IServiceBrokerClientConfigurator> configure)
    {
        var services = new ServiceCollection();
        var configurator = new ServiceBrokerClientConfigurator(services);
        configurator.UseBrokerService(o => o.ApplicationName = "precedence-test");
        configure(configurator);
        return configurator.BuildSnapshot(registry, formatter);
    }

    private static ServiceProvider CreateHarnessProvider(
        Action<IServiceBrokerClientConfigurator> configure,
        Action<IServiceCollection>? extraServices = null)
    {
        var services = new ServiceCollection();
        extraServices?.Invoke(services);
        services.AddServiceBrokerTestHarness(configure, h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(200));
        return services.BuildServiceProvider();
    }

    [MessageType("urn:message:orders:i-order-domain-event:v1")]
    private interface IOrderDomainEvent
    {
        string OrderId { get; }
    }

    [MessageType("urn:message:orders:order-submitted-event:v1")]
    private sealed record OrderSubmittedEvent(string OrderId, decimal Amount) : IOrderDomainEvent;

    private sealed record SubmitOrderCommand(string OrderId, decimal Amount);

    private sealed record UnhandledCommand(string Value);

    private sealed record PingRequest(string Value);

    private sealed record PingResponse(string Value);

    private sealed class AlwaysFailOrderConsumer : IConsumer<SubmitOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("order failure");
    }

    private sealed class AlwaysFailOrderEventConsumer : IConsumer<OrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderSubmittedEvent> context, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("order event failure");
    }

    private sealed class SubmitOrderRpcOrRetryConsumer : IConsumer<SubmitOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken) =>
            throw new TimeoutException("transient");
    }

    private sealed class AlwaysFailRpcConsumer : IConsumer<PingRequest>
    {
        public Task ConsumeAsync(ConsumeContext<PingRequest> context, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("rpc boom");
    }

    private sealed class SubmitOrderFaultConsumer(TaskCompletionSource<Fault<SubmitOrderCommand>> tcs)
        : IConsumer<Fault<SubmitOrderCommand>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<SubmitOrderCommand>> context, CancellationToken cancellationToken)
        {
            tcs.TrySetResult(context.Message);
            return Task.CompletedTask;
        }
    }

    private sealed class TypedOrderEventFaultConsumer(TaskCompletionSource<ConsumeContext<Fault<OrderSubmittedEvent>>> tcs)
        : IConsumer<Fault<OrderSubmittedEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<OrderSubmittedEvent>> context, CancellationToken cancellationToken)
        {
            tcs.TrySetResult(context);
            return Task.CompletedTask;
        }
    }

    private sealed class CatchAllFaultConsumer(TaskCompletionSource<ConsumeContext<Fault>> tcs)
        : IConsumer<Fault>
    {
        public Task ConsumeAsync(ConsumeContext<Fault> context, CancellationToken cancellationToken)
        {
            tcs.TrySetResult(context);
            return Task.CompletedTask;
        }
    }

    private sealed class PolymorphicOrderEventFaultConsumer(TaskCompletionSource<ConsumeContext<Fault<IOrderDomainEvent>>> tcs)
        : IConsumer<Fault<IOrderDomainEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<IOrderDomainEvent>> context, CancellationToken cancellationToken)
        {
            tcs.TrySetResult(context);
            return Task.CompletedTask;
        }
    }

    private sealed class OrderConsumerA : IConsumer<SubmitOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class OrderConsumerB : IConsumer<SubmitOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class OrderConsumerC : IConsumer<SubmitOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class FaultOnConsumerDefinition : ConsumerDefinition<OrderConsumerB>
    {
        public FaultOnConsumerDefinition()
        {
            PublishFaults = true;
        }
    }

    private sealed class FaultOffConsumerDefinition : ConsumerDefinition<OrderConsumerC>
    {
        public FaultOffConsumerDefinition()
        {
            PublishFaults = false;
        }
    }

    private sealed class RecordingPublishObserver : IPublishObserver
    {
        public int PreCount { get; private set; }
        public int PostCount { get; private set; }
        public int FaultCount { get; private set; }
        public Exception? LastException { get; private set; }

        public Task PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken) where TMessage : class
        {
            PreCount++;
            return Task.CompletedTask;
        }

        public Task PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken) where TMessage : class
        {
            PostCount++;
            return Task.CompletedTask;
        }

        public Task PublishFaultAsync<TMessage>(PublishContext<TMessage> context, Exception exception, CancellationToken cancellationToken) where TMessage : class
        {
            FaultCount++;
            LastException = exception;
            return Task.CompletedTask;
        }
    }

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(EventId EventId, LogLevel Level, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue((eventId, logLevel, formatter(state, exception)));
    }

    private sealed class NoOpInMemoryBrokerObserver : IInMemoryBrokerObserver
    {
        public void OnSent(in InMemorySentObservation observation)
        {
        }

        public void OnPublished(OutgoingTransportMessage message, MessageEnvelope? envelope, int subscriberCount, bool fromConsumerAck)
        {
        }

        public void OnScheduled(ScheduledTransportMessage message, MessageEnvelope? envelope, bool fromConsumerAck)
        {
        }

        public void OnDeadLettered(DeadLetterEnvelope deadLetterEnvelope, MessageEnvelope? enrichedEnvelope)
        {
        }

        public void OnDeliverySettled(string endpointName, ReceivedClientDelivery delivery, MessageEnvelope? envelope, DeliverySettlementRequest settlement)
        {
        }
    }

    private sealed class NoOpConsumeStream : IBrokerConsumeStream
    {
        public DeliverySettlementRequest? LastSettlement { get; private set; }

        public IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(CancellationToken cancellationToken) =>
            AsyncEnumerable.Empty<ConsumeServerEvent>();

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            LastSettlement = settlement;
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
