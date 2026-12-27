using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-05</c>, <c>FR-014</c>–<c>FR-019</c>, and <c>FR-047</c>:
/// FIFO middleware filter execution, short-circuiting, per-message <c>AsyncServiceScope</c> isolation &amp; disposal,
/// explicit &amp; convention endpoint registration, and atomic downstream send buffering.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientPipelineAndDiTests
{
    private static readonly string[] ExpectedSendOrder = ["SendA:before", "SendB:before", "SendB:after", "SendA:after"];
    private static readonly string[] ExpectedPublishShortCircuit = ["PublishShortCircuit"];
    private static readonly string[] ExpectedConsumeAndForwardOrder =
    [
        "ConsumeA:before",
        "ConsumeB:before",
        "EndpointFilter:before",
        "Consumed:ORD-1",
        "SendA:before",
        "SendB:before",
        "SendB:after",
        "SendA:after",
        "EndpointFilter:after",
        "ConsumeB:after",
        "ConsumeA:after",
    ];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task FiltersExecuteInFifoOrderSupportShortCircuitingAndIsolateScopedDependencies()
    {
        var trace = new ExecutionTrace();
        var fakeTransport = new FakeBrokerGrpcTransport();

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(trace);
        services.AddSingleton<IBrokerGrpcTransport>(fakeTransport);
        services.AddScoped<ScopedAsyncTracker>();
        services.AddScoped<DownstreamOrderHelper>();

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "unit-client");
            cfg.AddSendFilter<SendFilterA>();
            cfg.AddSendFilter<SendFilterB>();
            cfg.AddPublishFilter<ShortCircuitPublishFilter>();
            cfg.AddConsumeFilter<ConsumeFilterA>();
            cfg.AddConsumeFilter<ConsumeFilterB>();
            cfg.AddConsumer<OrderUnitConsumer>();
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.ConfigureConsumer<OrderUnitConsumer>();
                ep.AddConsumeFilter<EndpointConsumeFilter>();
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        // 1. Outgoing Send filters execute FIFO and transmit envelope to transport
        IBus bus = provider.GetRequiredService<IBus>();
        ISendEndpoint ordersEndpoint = await bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        Guid originalCorrelationId = Guid.CreateVersion7();
        await ordersEndpoint.SendAsync(
            new UnitOrder("ORD-1"),
            ctx => ctx.CorrelationId = originalCorrelationId,
            TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedSendOrder, trace.Events);
        Assert.AreEqual(1, fakeTransport.SentMessages.Count);

        // 2. Publish filter short-circuiting works without hitting transport
        trace.Events.Clear();
        await bus.PublishAsync(new UnitOrder("ORD-SHORT"), TestContext.CancellationToken);
        CollectionAssert.AreEqual(ExpectedPublishShortCircuit, trace.Events);

        // 3. Consume dispatch creates fresh AsyncServiceScope, runs global + endpoint filters FIFO,
        //    propagates CorrelationId/CausationId via scoped ISendEndpointProvider, buffers downstream send, and disposes scope!
        trace.Events.Clear();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();

        OutgoingTransportMessage sentRaw = fakeTransport.SentMessages[0];
        MessageEnvelope sentEnvelope = serializer.DeserializeEnvelope(sentRaw.EnvelopeJsonUtf8);

        var delivery = new ReceivedClientDelivery(
            "del-1",
            sentRaw.EnvelopeJsonUtf8,
            new ServiceBrokerReceiveInfo("del-1", Guid.NewGuid(), Guid.NewGuid(), 1, "//servicebroker.net/services/orders", "//servicebroker.net/v1/contracts/messaging", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(config.Endpoints[0], delivery, TestContext.CancellationToken);

        Assert.IsTrue(settlement.IsAck);
        Assert.IsNotNull(settlement.DownstreamSends);
        Assert.AreEqual(1, settlement.DownstreamSends.Count);
        Assert.AreEqual("billing", settlement.DownstreamSends[0].EndpointName);

        MessageEnvelope downstreamEnvelope = serializer.DeserializeEnvelope(settlement.DownstreamSends[0].EnvelopeJsonUtf8);
        Assert.AreEqual(originalCorrelationId, downstreamEnvelope.CorrelationId);
        Assert.AreEqual(sentEnvelope.MessageId, downstreamEnvelope.CausationId);
        Assert.AreEqual("send-b", downstreamEnvelope.Headers["x-filter-b"]);

        Assert.AreEqual(1, trace.DisposedScopes.Count, "Expected IAsyncDisposable scoped dependency to be disposed deterministically.");

        // Second message must get a brand-new AsyncServiceScope instance!
        DeliverySettlementRequest settlement2 = await dispatcher.DispatchAsync(config.Endpoints[0], delivery, TestContext.CancellationToken);
        Assert.IsTrue(settlement2.IsAck);
        Assert.AreEqual(2, trace.DisposedScopes.Count);
        Assert.AreNotEqual(trace.DisposedScopes[0], trace.DisposedScopes[1]);

        CollectionAssert.AreEqual(ExpectedConsumeAndForwardOrder, trace.Events.Take(11).ToArray());
    }

    [TestMethod]
    public async Task FailingConsumerDiscardsBufferedDownstreamSendsAndDisposesScope()
    {
        var trace = new ExecutionTrace();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(trace);
        services.AddSingleton<IBrokerGrpcTransport>(new FakeBrokerGrpcTransport());
        services.AddScoped<ScopedAsyncTracker>();

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "unit-client");
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<FailingAfterSendConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        MessageEnvelope envelope = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
            new UnitOrder("ORD-FAIL"),
            registry,
            "test-app");

        var delivery = new ReceivedClientDelivery(
            "del-fail",
            serializer.SerializeEnvelope(envelope),
            new ServiceBrokerReceiveInfo("del-fail", Guid.NewGuid(), Guid.NewGuid(), 1, "//servicebroker.net/services/orders", "//servicebroker.net/v1/contracts/messaging", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(config.Endpoints[0], delivery, TestContext.CancellationToken);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual(DeadLetterReason.NonRetryableException, settlement.DeadLetterReason);
        Assert.IsNull(settlement.DownstreamSends);
        Assert.AreEqual(1, trace.DisposedScopes.Count, "Scoped dependencies must still dispose on consumer exception.");
    }

    [TestMethod]
    public void ConventionConfigureEndpointsDuplicateRejectionAndValidationWork()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "conv-app");
            cfg.AddConsumer<SampleConventionConsumer>();
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();
        Assert.AreEqual(1, snapshot.Endpoints.Count);
        Assert.AreEqual("sample-convention", snapshot.Endpoints[0].EndpointName);

        // Duplicate endpoint rejected
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
        {
            new ServiceCollection().AddServiceBrokerClient(cfg =>
            {
                cfg.ReceiveEndpoint("orders", _ => { });
                cfg.ReceiveEndpoint("orders", _ => { });
            });
        });

        // Non-consumer rejected
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
        {
            new ServiceCollection().AddServiceBrokerClient(cfg => cfg.AddConsumer<NotAConsumer>());
        });
    }

    [TestMethod]
    public async Task UnhandledMessageAndCorruptPayloadFollowConfiguredPolicies()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(new FakeBrokerGrpcTransport());

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "policy-app");
            cfg.ReceiveEndpoint("discard-ep", ep => ep.UnhandledMessagePolicy = UnhandledMessagePolicy.LogAndDiscard);
            cfg.ReceiveEndpoint("dlq-ep", ep => ep.UnhandledMessagePolicy = UnhandledMessagePolicy.MoveToDeadLetter);
        });

        await using ServiceProvider provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        byte[] validBytes = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new UnitOrder("ORD-X"), registry, "app")).ToArray();

        var validDelivery = new ReceivedClientDelivery(
            "d1",
            validBytes,
            new ServiceBrokerReceiveInfo("d1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            false);

        ClientEndpointRegistration discardEp = config.Endpoints.Single(static e => e.EndpointName == "discard-ep");
        ClientEndpointRegistration dlqEp = config.Endpoints.Single(static e => e.EndpointName == "dlq-ep");

        DeliverySettlementRequest discardResult = await dispatcher.DispatchAsync(discardEp, validDelivery, TestContext.CancellationToken);
        Assert.IsFalse(discardResult.IsAck);
        Assert.AreEqual(ClientNackAction.Discard, discardResult.NackAction);

        DeliverySettlementRequest dlqResult = await dispatcher.DispatchAsync(dlqEp, validDelivery, TestContext.CancellationToken);
        Assert.IsFalse(dlqResult.IsAck);
        Assert.AreEqual(DeadLetterReason.UnhandledMessageType, dlqResult.DeadLetterReason);

        var corruptDelivery = validDelivery with { EnvelopeJsonUtf8 = "{bad"u8.ToArray() };
        DeliverySettlementRequest corruptResult = await dispatcher.DispatchAsync(dlqEp, corruptDelivery, TestContext.CancellationToken);
        Assert.IsFalse(corruptResult.IsAck);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, corruptResult.DeadLetterReason);
    }

    private sealed class ExecutionTrace
    {
        public List<string> Events { get; } = [];
        public List<Guid> DisposedScopes { get; } = [];
    }

    private sealed class ScopedAsyncTracker(ExecutionTrace trace) : IAsyncDisposable
    {
        public Guid ScopeId { get; } = Guid.NewGuid();

        public ValueTask DisposeAsync()
        {
            trace.DisposedScopes.Add(ScopeId);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class DownstreamOrderHelper(ISendEndpointProvider sendEndpointProvider)
    {
        public async Task ForwardToBillingAsync(string orderId, CancellationToken ct)
        {
            ISendEndpoint billing = await sendEndpointProvider.GetSendEndpointAsync("billing", ct);
            await billing.SendAsync(new UnitBillingCommand(orderId), ct);
        }
    }

    [MessageType("urn:message:unit:order:v1")]
    private sealed record UnitOrder(string OrderId);

    [MessageType("urn:message:unit:billing:v1")]
    private sealed record UnitBillingCommand(string OrderId);

    private sealed class OrderUnitConsumer(ExecutionTrace trace, ScopedAsyncTracker tracker, DownstreamOrderHelper helper)
        : IConsumer<UnitOrder>
    {
        public async Task ConsumeAsync(ConsumeContext<UnitOrder> context, CancellationToken cancellationToken = default)
        {
            _ = tracker.ScopeId;
            trace.Events.Add($"Consumed:{context.Message.OrderId}");
            await helper.ForwardToBillingAsync(context.Message.OrderId, cancellationToken);
        }
    }

    private sealed class FailingAfterSendConsumer(ScopedAsyncTracker tracker) : IConsumer<UnitOrder>
    {
        public async Task ConsumeAsync(ConsumeContext<UnitOrder> context, CancellationToken cancellationToken = default)
        {
            _ = tracker.ScopeId;
            ISendEndpoint billing = await context.GetSendEndpointAsync("billing", cancellationToken);
            await billing.SendAsync(new UnitBillingCommand(context.Message.OrderId), cancellationToken);
            throw new InvalidOperationException("Simulated consumer failure after downstream send.");
        }
    }

    private sealed class SampleConventionConsumer : IConsumer<UnitOrder>
    {
        public Task ConsumeAsync(ConsumeContext<UnitOrder> context, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class NotAConsumer;

    private sealed class SendFilterA(ExecutionTrace trace) : ISendFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("SendA:before");
            await next(context, cancellationToken);
            trace.Events.Add("SendA:after");
        }
    }

    private sealed class SendFilterB(ExecutionTrace trace) : ISendFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("SendB:before");
            context.Headers["x-filter-b"] = "send-b";
            await next(context, cancellationToken);
            trace.Events.Add("SendB:after");
        }
    }

    private sealed class ShortCircuitPublishFilter(ExecutionTrace trace) : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("PublishShortCircuit");
            return Task.CompletedTask;
        }
    }

    private sealed class ConsumeFilterA(ExecutionTrace trace) : IConsumeFilter
    {
        public async Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("ConsumeA:before");
            await next(context, cancellationToken);
            trace.Events.Add("ConsumeA:after");
        }
    }

    private sealed class ConsumeFilterB(ExecutionTrace trace) : IConsumeFilter
    {
        public async Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("ConsumeB:before");
            await next(context, cancellationToken);
            trace.Events.Add("ConsumeB:after");
        }
    }

    private sealed class EndpointConsumeFilter(ExecutionTrace trace) : IConsumeFilter
    {
        public async Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            trace.Events.Add("EndpointFilter:before");
            await next(context, cancellationToken);
            trace.Events.Add("EndpointFilter:after");
        }
    }

    private sealed class FakeBrokerGrpcTransport : IBrokerGrpcTransport
    {
        public List<OutgoingTransportMessage> SentMessages { get; } = [];
        public List<OutgoingTransportMessage> PublishedMessages { get; } = [];

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            SentMessages.Add(message);
            return Task.CompletedTask;
        }

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            SentMessages.AddRange(messages);
            return Task.CompletedTask;
        }

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            PublishedMessages.Add(message);
            return Task.FromResult(1);
        }

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            PublishedMessages.AddRange(messages);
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
