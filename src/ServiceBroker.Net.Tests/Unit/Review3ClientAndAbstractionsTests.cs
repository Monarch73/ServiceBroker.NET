using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Regression unit tests for Review #3 Client &amp; Abstractions fixes (Majors #7–#10 in <c>docs/todo3.md</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Review3ClientAndAbstractionsTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task GrpcBrokerTransport_SupportsIdempotentSyncAndAsyncDisposal()
    {
        using var handler = new NoOpHttpMessageHandler();
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5099"),
            ApplicationName = "m7-sync-dispose-test",
            ConfigureGrpcChannel = ch => ch.HttpHandler = handler,
        };

        var transport = new GrpcBrokerTransport(options, TimeProvider.System);
        Assert.IsInstanceOfType<IDisposable>(transport);
        Assert.IsInstanceOfType<IAsyncDisposable>(transport);

        ((IDisposable)transport).Dispose();
        ((IDisposable)transport).Dispose();
        await ((IAsyncDisposable)transport).DisposeAsync();

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri("http://localhost:5099");
                opt.ApplicationName = "m7-di-dispose-test";
                opt.ConfigureGrpcChannel = ch => ch.HttpHandler = new NoOpHttpMessageHandler();
            });
        });

        ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        _ = provider.GetRequiredService<IBrokerGrpcTransport>();
        provider.Dispose();
        provider.Dispose();
    }

    [TestMethod]
    public async Task ScopedSendAndPublish_OutsideConsumerScope_PreserveActiveScopeForFilters()
    {
        var transport = new RecordingScopeTransport();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddScoped<ScopedTenantState>();

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "m8-send-pub-scope");
            cfg.AddSendFilter<ScopedTenantSendFilter>();
            cfg.AddPublishFilter<ScopedTenantPublishFilter>();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();

        await using (AsyncServiceScope httpScope = provider.CreateAsyncScope())
        {
            ScopedTenantState tenant = httpScope.ServiceProvider.GetRequiredService<ScopedTenantState>();
            tenant.TenantId = "tenant-http-123";

            ISendEndpointProvider sendProvider = httpScope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();
            ISendEndpoint endpoint = await sendProvider.GetSendEndpointAsync("orders", TestContext.CancellationToken);

            await endpoint.SendAsync(new M8Command("s-1"), TestContext.CancellationToken);
            await endpoint.SendBatchAsync([new M8Command("s-2"), new M8Command("s-3")], cancellationToken: TestContext.CancellationToken);

            IPublishEndpoint publishEndpoint = httpScope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            await publishEndpoint.PublishAsync(new M8Event("p-1"), TestContext.CancellationToken);
            await publishEndpoint.PublishAsync(
                new M8Event("p-2"),
                ctx => ctx.Headers["x-custom"] = "val",
                TestContext.CancellationToken);
            await publishEndpoint.PublishBatchAsync([new M8Event("p-3")], cancellationToken: TestContext.CancellationToken);
        }

        Assert.HasCount(3, transport.SentMessages);
        foreach (OutgoingTransportMessage sent in transport.SentMessages)
        {
            MessageEnvelope env = serializer.DeserializeEnvelope(sent.EnvelopeJsonUtf8);
            Assert.AreEqual("tenant-http-123", env.Headers["x-tenant-id"]);
        }

        Assert.HasCount(3, transport.PublishedMessages);
        foreach (OutgoingTransportMessage pub in transport.PublishedMessages)
        {
            MessageEnvelope env = serializer.DeserializeEnvelope(pub.EnvelopeJsonUtf8);
            Assert.AreEqual("tenant-http-123", env.Headers["x-tenant-id"]);
        }

        // Root singleton IBus outside any scope still creates a fresh scope without ambient tenant state.
        IBus bus = provider.GetRequiredService<IBus>();
        ISendEndpoint rootEndpoint = await bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        await rootEndpoint.SendAsync(new M8Command("s-root"), TestContext.CancellationToken);

        MessageEnvelope rootEnv = serializer.DeserializeEnvelope(transport.SentMessages[^1].EnvelopeJsonUtf8);
        Assert.IsFalse(rootEnv.Headers.ContainsKey("x-tenant-id"));
    }

    [TestMethod]
    public async Task ScopedRequestClient_OutsideAndInsideConsumerScope_PreservesActiveScopeForSendFilters()
    {
        var transport = new RecordingScopeTransport();
        var registry = new MessageTypeRegistry();
        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope replyEnv = serializer.CreateEnvelope(new M8Reply("ok"), registry, "svc");
        transport.NextRequestResponse = new BrokerRequestTransportResponse(false, serializer.SerializeEnvelope(replyEnv));

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddScoped<ScopedTenantState>();

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "m8-req-scope");
            cfg.AddSendFilter<ScopedTenantSendFilter>();
            cfg.AddConsumeFilter<ScopedTenantConsumeFilter>();
            cfg.AddRequestClient<M8Request>("orders-rpc", TimeSpan.FromSeconds(5));
            cfg.ReceiveEndpoint("orders-in", ep => ep.ConfigureConsumer<M8RequestingConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        // 1. Outside consumer scope (e.g., ASP.NET Core HTTP request scope)
        await using (AsyncServiceScope httpScope = provider.CreateAsyncScope())
        {
            httpScope.ServiceProvider.GetRequiredService<ScopedTenantState>().TenantId = "tenant-req-456";
            IRequestClient<M8Request> reqClient = httpScope.ServiceProvider.GetRequiredService<IRequestClient<M8Request>>();
            Response<M8Reply> reply = await reqClient.GetResponseAsync<M8Reply>(new M8Request("r-1"), TestContext.CancellationToken);
            Assert.AreEqual("ok", reply.Message.Status);
        }

        Assert.HasCount(1, transport.Requests);
        MessageEnvelope httpReqEnvelope = serializer.DeserializeEnvelope(transport.Requests[0].EnvelopeJsonUtf8);
        Assert.AreEqual("tenant-req-456", httpReqEnvelope.Headers["x-tenant-id"]);

        // 2. Inside consumer scope: scoped ConsumeFilter sets TenantId and scoped IRequestClient<T> reads it + inherits correlation
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();

        Guid incomingCorrelation = Guid.CreateVersion7();
        MessageEnvelope incomingEnvelope = serializer.CreateEnvelope(
            new M8Trigger("go"),
            registry,
            "caller",
            context: new SendContext { CorrelationId = incomingCorrelation });
        incomingEnvelope = incomingEnvelope with { MessageId = Guid.CreateVersion7() };
        ReadOnlyMemory<byte> incomingBytes = serializer.SerializeEnvelope(incomingEnvelope);

        var delivery = new ReceivedClientDelivery(
            "del-m8-1",
            incomingBytes,
            new ServiceBrokerReceiveInfo(
                "del-m8-1",
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                "//servicebroker.net/services/orders-in",
                "//servicebroker.net/v1/contracts/messaging",
                0,
                0,
                DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(config.Endpoints[0], delivery, TestContext.CancellationToken);
        Assert.IsTrue(settlement.IsAck);

        Assert.HasCount(2, transport.Requests);
        MessageEnvelope consumerReqEnvelope = serializer.DeserializeEnvelope(transport.Requests[1].EnvelopeJsonUtf8);
        Assert.AreEqual("tenant-consume-789", consumerReqEnvelope.Headers["x-tenant-id"]);
        Assert.AreEqual(incomingCorrelation, consumerReqEnvelope.CorrelationId);
        Assert.AreEqual(incomingEnvelope.MessageId, consumerReqEnvelope.CausationId);
    }

    [TestMethod]
    public async Task MessageDispatcher_PayloadDeserializationFailure_DeadLettersAsDeserializationFailedWithoutRetry()
    {
        var counter = new ConsumerInvocationCounter();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingScopeTransport());
        services.AddSingleton(counter);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "m9-deser-dlq");
            cfg.ReceiveEndpoint("m9-orders", ep =>
            {
                ep.ConfigureConsumer<M9OrderConsumer>();
                ep.UseImmediateRetry(r => r.Immediate(3).Handle<Exception>());
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(5)).Handle<Exception>());
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        RegisteredMessageType orderReg = registry.Register<M9Order>();
        using JsonDocument badPayloadDoc = JsonDocument.Parse("""{"OrderId":"o-1","Quantity":"not-a-number"}""");
        var validEnvelopeBadPayload = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = orderReg.PrimaryUrn,
            MessageTypes = [orderReg.PrimaryUrn],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "upstream",
            Payload = badPayloadDoc.RootElement.Clone(),
        };

        var delivery = new ReceivedClientDelivery(
            "del-m9-bad-payload",
            serializer.SerializeEnvelope(validEnvelopeBadPayload),
            new ServiceBrokerReceiveInfo(
                "del-m9-bad-payload",
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                "//servicebroker.net/services/m9-orders",
                "//servicebroker.net/v1/contracts/messaging",
                0,
                0,
                DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(
            config.Endpoints[0],
            delivery,
            TestContext.CancellationToken);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, settlement.NackAction);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, settlement.DeadLetterReason);
        Assert.AreEqual(0, settlement.RetryAttempts);
        Assert.AreEqual(0, counter.Count);

        // Also verify custom serializer throwing MessageSerializationException in DeserializePayload
        var customDispatcher = new MessageDispatcher(
            provider.GetRequiredService<IServiceScopeFactory>(),
            config,
            registry,
            new PayloadThrowingSerializer(serializer),
            provider.GetRequiredService<MessageUpcasterPipeline>(),
            NullLogger<MessageDispatcher>.Instance);

        DeliverySettlementRequest customSettlement = await customDispatcher.DispatchAsync(
            config.Endpoints[0],
            delivery,
            TestContext.CancellationToken);

        Assert.IsFalse(customSettlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, customSettlement.NackAction);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, customSettlement.DeadLetterReason);
        Assert.AreEqual(0, customSettlement.RetryAttempts);
        Assert.AreEqual(0, counter.Count);
    }

    [TestMethod]
    public void SensitiveDataRedactor_ScrubsTrailingAndMiddleSqlPasswordsWithCommasAndSpaces_WithoutOverRedactingProse()
    {
        string trailingComma = SensitiveDataRedactor.ScrubSecrets(
            "Server=db;User Id=sa;Password=My,Strong!Pass");
        Assert.AreEqual("Server=db;User Id=sa;Password=[REDACTED]", trailingComma);

        string trailingSpaces = SensitiveDataRedactor.ScrubSecrets(
            "Server=db;Pwd=my secret pass");
        Assert.AreEqual("Server=db;Pwd=[REDACTED]", trailingSpaces);

        string middleCommaAndSpaces = SensitiveDataRedactor.ScrubSecrets(
            "Server=db;Password=a, b c;Encrypt=True");
        Assert.AreEqual("Server=db;Password=[REDACTED];Encrypt=True", middleCommaAndSpaces);

        string leadingPassword = SensitiveDataRedactor.ScrubSecrets(
            "Password=lead,secret;Server=db");
        Assert.AreEqual("Password=[REDACTED];Server=db", leadingPassword);

        string newlineTerminated = SensitiveDataRedactor.ScrubSecrets(
            "Server=db;Password=multi,line\nServer=other");
        Assert.AreEqual("Server=db;Password=[REDACTED]\nServer=other", newlineTerminated);

        string prose = SensitiveDataRedactor.ScrubSecrets(
            "Login failed (Password=secret, please retry)");
        Assert.AreEqual("Login failed (Password=[REDACTED], please retry)", prose);
    }

    [MessageType("urn:message:rev3:m8-cmd:v1")]
    private sealed record M8Command(string Id);

    [MessageType("urn:message:rev3:m8-evt:v1")]
    private sealed record M8Event(string Id);

    [MessageType("urn:message:rev3:m8-req:v1")]
    private sealed record M8Request(string Id);

    [MessageType("urn:message:rev3:m8-reply:v1")]
    private sealed record M8Reply(string Status);

    [MessageType("urn:message:rev3:m8-trigger:v1")]
    private sealed record M8Trigger(string Action);

    [MessageType("urn:message:rev3:m9-order:v1")]
    private sealed record M9Order(string OrderId, int Quantity);

    private sealed class ScopedTenantState
    {
        public string? TenantId { get; set; }
    }

    private sealed class ScopedTenantSendFilter(ScopedTenantState state) : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            if (!string.IsNullOrEmpty(state.TenantId))
            {
                context.Headers["x-tenant-id"] = state.TenantId;
            }

            return next(context, cancellationToken);
        }
    }

    private sealed class ScopedTenantPublishFilter(ScopedTenantState state) : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            if (!string.IsNullOrEmpty(state.TenantId))
            {
                context.Headers["x-tenant-id"] = state.TenantId;
            }

            return next(context, cancellationToken);
        }
    }

    private sealed class ScopedTenantConsumeFilter(ScopedTenantState state) : IConsumeFilter
    {
        public Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            state.TenantId = "tenant-consume-789";
            return next(context, cancellationToken);
        }
    }

    private sealed class M8RequestingConsumer(IRequestClient<M8Request> requestClient) : IConsumer<M8Trigger>
    {
        public async Task ConsumeAsync(ConsumeContext<M8Trigger> context, CancellationToken cancellationToken = default)
        {
            Response<M8Reply> reply = await requestClient.GetResponseAsync<M8Reply>(
                new M8Request(context.Message.Action),
                cancellationToken);
            Assert.AreEqual("ok", reply.Message.Status);
        }
    }

    private sealed class ConsumerInvocationCounter
    {
        public int Count { get; set; }
    }

    private sealed class M9OrderConsumer(ConsumerInvocationCounter counter) : IConsumer<M9Order>
    {
        public Task ConsumeAsync(ConsumeContext<M9Order> context, CancellationToken cancellationToken = default)
        {
            counter.Count++;
            return Task.CompletedTask;
        }
    }

    private sealed class PayloadThrowingSerializer(IMessageSerializer inner) : IMessageSerializer
    {
        public string ContentType => inner.ContentType;

        public ReadOnlyMemory<byte> SerializeEnvelope(MessageEnvelope envelope) => inner.SerializeEnvelope(envelope);

        public MessageEnvelope DeserializeEnvelope(ReadOnlyMemory<byte> body) => inner.DeserializeEnvelope(body);

        public JsonElement SerializePayload(object message, Type messageType) => inner.SerializePayload(message, messageType);

        public object DeserializePayload(JsonElement payload, Type targetType) =>
            throw new MessageSerializationException("Simulated payload deserialization error.");
    }

    private sealed class RecordingScopeTransport : IBrokerGrpcTransport
    {
        public List<OutgoingTransportMessage> SentMessages { get; } = [];
        public List<OutgoingTransportMessage> PublishedMessages { get; } = [];
        public List<(string? Destination, Guid RequestMessageId, ReadOnlyMemory<byte> EnvelopeJsonUtf8)> Requests { get; } = [];
        public BrokerRequestTransportResponse? NextRequestResponse { get; set; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;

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
            throw new NotSupportedException();

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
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
            CancellationToken cancellationToken)
        {
            Requests.Add((destinationEndpoint, requestMessageId, requestEnvelopeJsonUtf8));
            return Task.FromResult(NextRequestResponse ?? throw new InvalidOperationException("No mock response configured."));
        }

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new InvalidOperationException("Should not be called.");

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class NoOpHttpMessageHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            throw new NotSupportedException("Network calls are not expected in unit test.");
    }
}
