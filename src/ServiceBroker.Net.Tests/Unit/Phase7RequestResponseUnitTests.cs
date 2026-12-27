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
/// Phase 7 unit tests covering <c>FR-029</c>–<c>FR-031</c> and <c>ADR-009</c>:
/// <see cref="IRequestClient{TRequest}"/> single and dual-discriminated responses, remote <see cref="RequestFaultException"/>,
/// <see cref="RequestTimeoutException"/>, DI scoped resolution, <see cref="ConsumeContext.RespondAsync{TResponse}(TResponse, CancellationToken)"/>
/// guards, and <see cref="ClientNackAction.RequestFault"/> fault settlements.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase7RequestResponseUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task RequestClientHandlesSingleDualResponsesFaultsTimeoutsAndDiResolution()
    {
        var fakeTransport = new FakeRequestBrokerTransport();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(fakeTransport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "req-unit-client");
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        IBus bus = provider.GetRequiredService<IBus>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        // 1. Single response happy path (explicit destinationEndpoint + SendContext configure)
        fakeTransport.Handler = (dest, reqId, reqBytes, timeout) =>
        {
            Assert.AreEqual("inventory", dest);
            MessageEnvelope reqEnv = serializer.DeserializeEnvelope(reqBytes);
            Assert.AreEqual("request", reqEnv.Headers[ServiceBrokerHeaders.MessageKind]);
            Assert.AreEqual("val-1", reqEnv.Headers["x-req"]);

            MessageEnvelope respEnv = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
                new StockAvailable("SKU-1", 42),
                registry,
                "inventory") with
            {
                CorrelationId = reqEnv.CorrelationId,
                CausationId = reqEnv.MessageId,
            };
            return Task.FromResult(new BrokerRequestTransportResponse(false, serializer.SerializeEnvelope(respEnv)));
        };

        IRequestClient<CheckStockRequest> client = bus.CreateRequestClient<CheckStockRequest>("inventory", TimeSpan.FromSeconds(5));
        Response<StockAvailable> single = await client.GetResponseAsync<StockAvailable>(
            new CheckStockRequest("SKU-1", 5),
            ctx => ctx.Headers["x-req"] = "val-1",
            TestContext.CancellationToken);

        Assert.AreEqual("SKU-1", single.Message.Sku);
        Assert.AreEqual(42, single.Message.QuantityOnHand);

        // 2. Dual discriminated response (branch 1 & branch 2) via DI-injected scoped IRequestClient<T>
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        IRequestClient<CheckStockRequest> scopedClient = scope.ServiceProvider.GetRequiredService<IRequestClient<CheckStockRequest>>();

        fakeTransport.Handler = (dest, _, reqBytes, _) =>
        {
            Assert.IsNull(dest);
            MessageEnvelope reqEnv = serializer.DeserializeEnvelope(reqBytes);
            var req = (CheckStockRequest)serializer.DeserializePayload(reqEnv.Payload, typeof(CheckStockRequest));
            object reply = req.Quantity <= 10
                ? new StockAvailable(req.Sku, 10)
                : new StockInsufficient(req.Sku, 10, req.Quantity);

            MessageEnvelope respEnv = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
                reply,
                registry,
                "inventory") with
            {
                CorrelationId = reqEnv.CorrelationId,
                CausationId = reqEnv.MessageId,
            };
            return Task.FromResult(new BrokerRequestTransportResponse(false, serializer.SerializeEnvelope(respEnv)));
        };

        Response<StockAvailable, StockInsufficient> branch1 = await scopedClient.GetResponseAsync<StockAvailable, StockInsufficient>(
            new CheckStockRequest("SKU-A", 3),
            TestContext.CancellationToken);
        Assert.IsTrue(branch1.Is(out Response<StockAvailable>? avail));
        Assert.IsFalse(branch1.Is(out Response<StockInsufficient>? _));
        Assert.AreEqual(10, avail.Message.QuantityOnHand);

        Response<StockAvailable, StockInsufficient> branch2 = await scopedClient.GetResponseAsync<StockAvailable, StockInsufficient>(
            new CheckStockRequest("SKU-B", 50),
            ctx => ctx.Headers["x-mode"] = "dual",
            TestContext.CancellationToken);
        Assert.IsTrue(branch2.Is(out Response<StockInsufficient>? insuff));
        Assert.AreEqual(50, insuff.Message.Requested);

        // 3. Remote fault propagates as typed RequestFaultException
        fakeTransport.Handler = (_, reqId, _, _) =>
        {
            var faultPayload = new RequestFaultPayload(reqId, DateTimeOffset.UtcNow, "System.ArgumentException", "Invalid SKU", "BAD_SKU");
            MessageEnvelope faultEnv = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(faultPayload, registry, "inventory");
            return Task.FromResult(new BrokerRequestTransportResponse(true, serializer.SerializeEnvelope(faultEnv)));
        };

        var faultEx = await Assert.ThrowsExactlyAsync<RequestFaultException>(async () =>
            await client.GetResponseAsync<StockAvailable>(new CheckStockRequest("BAD", 1), TestContext.CancellationToken));
        Assert.AreEqual("System.ArgumentException", faultEx.RemoteExceptionType);
        Assert.AreEqual("Invalid SKU", faultEx.RemoteMessage);
        Assert.AreEqual("BAD_SKU", faultEx.ErrorCode);

        // 4. Timeout propagates as RequestTimeoutException
        fakeTransport.Handler = (_, reqId, _, timeout) => throw new RequestTimeoutException(reqId, timeout);
        await Assert.ThrowsExactlyAsync<RequestTimeoutException>(async () =>
            await client.GetResponseAsync<StockAvailable>(new CheckStockRequest("SLOW", 1), TestContext.CancellationToken, TimeSpan.FromMilliseconds(200)));

        // 5. Unexpected response contract throws MessageSerializationException
        fakeTransport.Handler = (_, _, _, _) =>
        {
            MessageEnvelope wrongEnv = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
                new UnrelatedReply("oops"),
                registry,
                "inventory");
            return Task.FromResult(new BrokerRequestTransportResponse(false, serializer.SerializeEnvelope(wrongEnv)));
        };

        await Assert.ThrowsExactlyAsync<MessageSerializationException>(async () =>
            await client.GetResponseAsync<StockAvailable>(new CheckStockRequest("SKU-1", 1), TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<MessageSerializationException>(async () =>
            await client.GetResponseAsync<StockAvailable, StockInsufficient>(new CheckStockRequest("SKU-1", 1), TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ConsumeContextRespondAsyncEnforcesRequestExpectationSingleReplyAndFaultNack()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(new FakeRequestBrokerTransport());

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "responder-unit");
            cfg.ReceiveEndpoint("responder", ep => ep.ConfigureConsumer<UnitResponderConsumer>());
            cfg.ReceiveEndpoint("double-responder", ep => ep.ConfigureConsumer<DoubleRespondConsumer>());
            cfg.ReceiveEndpoint("fault-responder", ep => ep.ConfigureConsumer<ThrowingRequestConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        Guid corrId = Guid.CreateVersion7();
        MessageEnvelope reqEnv = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
            new CheckStockRequest("SKU-9", 2),
            registry,
            "caller") with
        {
            CorrelationId = corrId,
        };
        ReadOnlyMemory<byte> reqBytes = serializer.SerializeEnvelope(reqEnv);

        var brokerInfo = new ServiceBrokerReceiveInfo("del-req", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30));

        // 1. Valid request delivery -> ACK carries serialized response envelope with propagated CorrelationId & CausationId
        ClientEndpointRegistration responderEp = config.Endpoints.Single(static e => e.EndpointName == "responder");
        DeliverySettlementRequest ack = await dispatcher.DispatchAsync(
            responderEp,
            new ReceivedClientDelivery("del-req", reqBytes, brokerInfo, ExpectsResponse: true),
            TestContext.CancellationToken);

        Assert.IsTrue(ack.IsAck);
        Assert.IsTrue(ack.ResponseEnvelopeBytes.HasValue);
        MessageEnvelope respEnv = serializer.DeserializeEnvelope(ack.ResponseEnvelopeBytes.Value);
        Assert.AreEqual(corrId, respEnv.CorrelationId);
        Assert.AreEqual(reqEnv.MessageId, respEnv.CausationId);
        Assert.AreEqual("response", respEnv.Headers[ServiceBrokerHeaders.MessageKind]);

        // 2. Non-request delivery calling RespondAsync fails cleanly (DeadLetter on non-request)
        DeliverySettlementRequest nonReqFail = await dispatcher.DispatchAsync(
            responderEp,
            new ReceivedClientDelivery("del-nonreq", reqBytes, brokerInfo, ExpectsResponse: false),
            TestContext.CancellationToken);
        Assert.IsFalse(nonReqFail.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, nonReqFail.NackAction);

        // 3. Double RespondAsync fails with RequestFault NACK and discards buffered response
        ClientEndpointRegistration doubleEp = config.Endpoints.Single(static e => e.EndpointName == "double-responder");
        DeliverySettlementRequest doubleFail = await dispatcher.DispatchAsync(
            doubleEp,
            new ReceivedClientDelivery("del-double", reqBytes, brokerInfo, ExpectsResponse: true),
            TestContext.CancellationToken);
        Assert.IsFalse(doubleFail.IsAck);
        Assert.AreEqual(ClientNackAction.RequestFault, doubleFail.NackAction);
        Assert.IsNull(doubleFail.ResponseEnvelopeBytes);

        // 4. Throwing consumer on request delivery returns RequestFault NACK without stack trace by default (SPEC-05 §5.2)
        ClientEndpointRegistration faultEp = config.Endpoints.Single(static e => e.EndpointName == "fault-responder");
        DeliverySettlementRequest faultNack = await dispatcher.DispatchAsync(
            faultEp,
            new ReceivedClientDelivery("del-fault", reqBytes, brokerInfo, ExpectsResponse: true),
            TestContext.CancellationToken);
        Assert.IsFalse(faultNack.IsAck);
        Assert.AreEqual(ClientNackAction.RequestFault, faultNack.NackAction);
        Assert.AreEqual(typeof(InvalidOperationException).FullName, faultNack.ExceptionType);
        Assert.AreEqual("Simulated request consumer boom", faultNack.FaultMessage);
        Assert.IsNull(faultNack.StackTrace, "Stack trace must be excluded by default unless IncludeExceptionDetailsInFaults=true.");
    }

    [MessageType("urn:message:req7:check-stock:v1")]
    private sealed record CheckStockRequest(string Sku, int Quantity);

    [MessageType("urn:message:req7:stock-available:v1")]
    private sealed record StockAvailable(string Sku, int QuantityOnHand);

    [MessageType("urn:message:req7:stock-insufficient:v1")]
    private sealed record StockInsufficient(string Sku, int Available, int Requested);

    [MessageType("urn:message:req7:unrelated:v1")]
    private sealed record UnrelatedReply(string Note);

    private sealed class UnitResponderConsumer : IConsumer<CheckStockRequest>
    {
        public Task ConsumeAsync(ConsumeContext<CheckStockRequest> context, CancellationToken cancellationToken = default) =>
            context.RespondAsync(
                new StockAvailable(context.Message.Sku, 100),
                ctx => ctx.Headers["x-responder"] = "ok",
                cancellationToken);
    }

    private sealed class DoubleRespondConsumer : IConsumer<CheckStockRequest>
    {
        public async Task ConsumeAsync(ConsumeContext<CheckStockRequest> context, CancellationToken cancellationToken = default)
        {
            await context.RespondAsync(new StockAvailable(context.Message.Sku, 1), cancellationToken);
            await context.RespondAsync(new StockAvailable(context.Message.Sku, 2), cancellationToken);
        }
    }

    private sealed class ThrowingRequestConsumer : IConsumer<CheckStockRequest>
    {
        public Task ConsumeAsync(ConsumeContext<CheckStockRequest> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Simulated request consumer boom");
    }

    private sealed class FakeRequestBrokerTransport : IBrokerGrpcTransport
    {
        public Func<string?, Guid, ReadOnlyMemory<byte>, TimeSpan, Task<BrokerRequestTransportResponse>>? Handler { get; set; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => throw new NotSupportedException();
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
            Handler is not null
                ? Handler(destinationEndpoint, requestMessageId, requestEnvelopeJsonUtf8, timeout)
                : throw new NotImplementedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotImplementedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
