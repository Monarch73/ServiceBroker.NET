using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Persistence;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Phase 6 unit tests covering <c>FR-025</c>–<c>FR-028</c> and <c>ADR-007</c>:
/// polymorphic subscription index deduplication, Phase 6 options validation, Client <c>PublishAsync</c> /
/// <c>ConsumeContext.PublishAsync</c> FIFO filters, atomic publish buffering, and interface-based polymorphic dispatch.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase6PubSubUnitTests
{
    private static readonly string[] ExpectedPublishFilterOrder = ["PubA:before", "PubB:before", "PubB:after", "PubA:after"];
    private static readonly string[] ExpectedUniqueServices =
    [
        "//servicebroker.net/services/base-audit",
        "//servicebroker.net/services/vip-audit",
    ];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void SubscriptionIndexResolveDeduplicatesPolymorphicSubscribersAndHandlesZeroMatches()
    {
        static SubscriptionIndexEntry CreateEntry(string messageType, string subscriberService) =>
            new(messageType, subscriberService, SubscriptionBindingKey.Unfiltered, null, null, HeaderMatchMode.All);

        var index = SubscriptionIndex.Build(
        [
            CreateEntry("urn:message:pub6:gold-order-submitted:v1", "//servicebroker.net/services/vip-audit"),
            CreateEntry("urn:message:pub6:order-submitted-iface:v1", "//servicebroker.net/services/vip-audit"),
            CreateEntry("urn:message:pub6:order-submitted-iface:v1", "//servicebroker.net/services/base-audit"),
        ]);
        static MessageRoutingContext FailOnEnvelopeAccess() =>
            throw new AssertFailedException("Unfiltered bindings must not read the envelope.");

        // Union across concrete + interface URNs deduplicates vip-audit to 1 entry and sorts deterministically
        IReadOnlyList<string> resolved = index.Resolve(
            ["urn:message:pub6:gold-order-submitted:v1", "urn:message:pub6:order-submitted-iface:v1"],
            FailOnEnvelopeAccess);

        CollectionAssert.AreEqual(ExpectedUniqueServices, resolved.ToArray());

        // 0 subscribers returns empty cleanly
        IReadOnlyList<string> empty = index.Resolve(
            ["urn:message:pub6:unknown:v1"], FailOnEnvelopeAccess);
        Assert.AreEqual(0, empty.Count);
        Assert.AreEqual(0, index.Resolve([], FailOnEnvelopeAccess).Count);
    }

    [TestMethod]
    public void ConnectionPoolGuardValidatesPhase6PubSubOptions()
    {
        var validator = new SqlServerTransportOptionsValidator();
        const string validConnectionString = "Server=sql.internal;Database=OrdersDb;";

        ValidateOptionsResult negativeCacheTtl = validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = validConnectionString,
            SubscriptionCacheTtl = TimeSpan.FromSeconds(-1),
        });
        Assert.IsTrue(negativeCacheTtl.Failed);
        Assert.Contains("SubscriptionCacheTtl cannot be negative.", negativeCacheTtl.FailureMessage, StringComparison.Ordinal);

        ValidateOptionsResult zeroBatch = validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = validConnectionString,
            MaxMulticastBatchSize = 0,
        });
        Assert.IsTrue(zeroBatch.Failed);
        Assert.Contains("MaxMulticastBatchSize must be between", zeroBatch.FailureMessage, StringComparison.Ordinal);

        ValidateOptionsResult overBatch = validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = validConnectionString,
            MaxMulticastBatchSize = 257,
        });
        Assert.IsTrue(overBatch.Failed);
        Assert.Contains("MaxMulticastBatchSize must be between", overBatch.FailureMessage, StringComparison.Ordinal);

        // Valid bounds pass cleanly
        ValidateOptionsResult valid = validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = validConnectionString,
            SubscriptionCacheTtl = TimeSpan.Zero,
            MaxMulticastBatchSize = 64,
        });
        Assert.IsTrue(valid.Succeeded);
    }

    [TestMethod]
    public async Task ClientBusAndConsumeContextPublishExecuteFiltersBufferAtomicallyAndDispatchPolymorphically()
    {
        var trace = new PublishTrace();
        var capturedInterfaceEvents = new CapturedEvents();
        var fakeTransport = new CapturingPublishTransport();

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(trace);
        services.AddSingleton(capturedInterfaceEvents);
        services.AddSingleton<IBrokerGrpcTransport>(fakeTransport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "phase6-unit-client");
            cfg.AddMessageType<GoldOrderSubmitted>();
            cfg.AddPublishFilter<PublishFilterA>();
            cfg.AddPublishFilter<PublishFilterB>();
            cfg.ReceiveEndpoint("base-audit", ep => ep.ConfigureConsumer<InterfaceOrderEventConsumer>());
            cfg.ReceiveEndpoint("failing-ep", ep => ep.ConfigureConsumer<FailingAfterPublishConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();

        // 1. IBus.PublishAsync runs IPublishFilter FIFO and transmits full polymorphic MessageTypes hierarchy
        IBus bus = provider.GetRequiredService<IBus>();
        Guid rootCorrelation = Guid.CreateVersion7();
        await bus.PublishAsync(
            new GoldOrderSubmitted("ORD-GOLD-1", 999m, "Platinum"),
            ctx =>
            {
                ctx.CorrelationId = rootCorrelation;
                ctx.PartitionKey = "tenant-a";
            },
            TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedPublishFilterOrder, trace.Events);
        Assert.AreEqual(1, fakeTransport.Published.Count);
        OutgoingTransportMessage pubMsg = fakeTransport.Published[0];
        Assert.AreEqual("tenant-a", pubMsg.PartitionKey);
        CollectionAssert.Contains(pubMsg.MessageTypes.ToArray(), "urn:message:pub6:gold-order-submitted:v1");
        CollectionAssert.Contains(pubMsg.MessageTypes.ToArray(), "urn:message:pub6:order-submitted-iface:v1");

        // 2. Dispatching GoldOrderSubmitted envelope to IConsumer<IOrderSubmittedEvent> deserializes polymorphically
        //    AND buffers downstream context.PublishAsync with automatic CorrelationId/CausationId propagation!
        trace.Events.Clear();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();

        MessageEnvelope incomingEnvelope = serializer.DeserializeEnvelope(pubMsg.EnvelopeJsonUtf8);
        var delivery = new ReceivedClientDelivery(
            "del-poly-1",
            pubMsg.EnvelopeJsonUtf8,
            new ServiceBrokerReceiveInfo("del-poly-1", Guid.NewGuid(), Guid.NewGuid(), 1, "//servicebroker.net/services/base-audit", "//servicebroker.net/v1/contracts/messaging", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        ClientEndpointRegistration baseAuditEp = config.Endpoints.Single(static e => e.EndpointName == "base-audit");
        DeliverySettlementRequest ack = await dispatcher.DispatchAsync(baseAuditEp, delivery, TestContext.CancellationToken);

        Assert.IsTrue(ack.IsAck);
        Assert.AreEqual(1, capturedInterfaceEvents.OrderIds.Count);
        Assert.AreEqual("ORD-GOLD-1", capturedInterfaceEvents.OrderIds[0]);
        Assert.IsNotNull(ack.DownstreamPublishes);
        Assert.AreEqual(1, ack.DownstreamPublishes.Count);

        MessageEnvelope downstreamPub = serializer.DeserializeEnvelope(ack.DownstreamPublishes[0].EnvelopeJsonUtf8);
        Assert.AreEqual(rootCorrelation, downstreamPub.CorrelationId);
        Assert.AreEqual(incomingEnvelope.MessageId, downstreamPub.CausationId);
        Assert.AreEqual("pub-b", downstreamPub.Headers["x-pub-b"]);

        // 3. Failing consumer after context.PublishAsync discards buffered publishes cleanly
        ClientEndpointRegistration failingEp = config.Endpoints.Single(static e => e.EndpointName == "failing-ep");
        DeliverySettlementRequest nack = await dispatcher.DispatchAsync(failingEp, delivery, TestContext.CancellationToken);
        Assert.IsFalse(nack.IsAck);
        Assert.IsNull(nack.DownstreamPublishes);
    }

    [MessageType("urn:message:pub6:order-submitted-iface:v1")]
    private interface IOrderSubmittedEvent
    {
        string OrderId { get; }
        decimal Amount { get; }
    }

    [MessageType("urn:message:pub6:gold-order-submitted:v1")]
    private sealed record GoldOrderSubmitted(string OrderId, decimal Amount, string Tier) : IOrderSubmittedEvent;

    [MessageType("urn:message:pub6:audit-recorded:v1")]
    private sealed record AuditRecordedEvent(string OrderId);

    private sealed class PublishTrace
    {
        public List<string> Events { get; } = [];
    }

    private sealed class CapturedEvents
    {
        public List<string> OrderIds { get; } = [];
    }

    private sealed class InterfaceOrderEventConsumer(CapturedEvents captured, IPublishEndpoint scopedPublisher)
        : IConsumer<IOrderSubmittedEvent>
    {
        public async Task ConsumeAsync(ConsumeContext<IOrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            captured.OrderIds.Add(context.Message.OrderId);
            await scopedPublisher.PublishAsync(new AuditRecordedEvent(context.Message.OrderId), cancellationToken);
        }
    }

    private sealed class FailingAfterPublishConsumer : IConsumer<IOrderSubmittedEvent>
    {
        public async Task ConsumeAsync(ConsumeContext<IOrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            await context.PublishAsync(new AuditRecordedEvent(context.Message.OrderId), cancellationToken);
            throw new InvalidOperationException("Simulated failure after buffered publish.");
        }
    }

    private sealed class PublishFilterA(PublishTrace trace) : IPublishFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("PubA:before");
            await next(context, cancellationToken);
            trace.Events.Add("PubA:after");
        }
    }

    private sealed class PublishFilterB(PublishTrace trace) : IPublishFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("PubB:before");
            context.Headers["x-pub-b"] = "pub-b";
            await next(context, cancellationToken);
            trace.Events.Add("PubB:after");
        }
    }

    private sealed class CapturingPublishTransport : IBrokerGrpcTransport
    {
        public List<OutgoingTransportMessage> Published { get; } = [];

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            Published.Add(message);
            return Task.FromResult(1);
        }

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            Published.AddRange(messages);
            return Task.CompletedTask;
        }

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            throw new NotImplementedException();

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            throw new NotImplementedException();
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
            throw new NotImplementedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotImplementedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
