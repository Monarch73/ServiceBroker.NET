using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Batch 1 Waves 1 &amp; 2: injectable <see cref="OutgoingMessagePipeline"/>,
/// <see cref="OutgoingDispatchSpec"/>, <see cref="RequestClientFactory"/>,
/// <see cref="MessageEnvelopeMatcher"/>, <see cref="BrokerSendEndpoint"/>,
/// <see cref="DeliverySettlementRequest"/> factories, <see cref="DeliverySettlementFactory"/>,
/// and <see cref="MessageDispatcher"/> decomposition and null guards.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientPipelineAndDispatcherRefactorUnitTests
{
    private static readonly string[] ExpectedScopeDisposalTimeline =
    [
        "ScopeCreated:1",
        "ConsumerAttempt:1",
        "ScopeDisposed:1",
        "RetryDelayStarted:250ms",
        "ScopeCreated:2",
        "ConsumerAttempt:2",
        "ScopeDisposed:2",
    ];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task OutgoingMessagePipeline_ExecuteSingleAsync_RunsFiltersStartsActivityInjectsTraceParentAndSetsBodySize()
    {
        const string endpointName = "w1-pipe-single-ep";
        var activities = new ConcurrentQueue<Activity>();
        using ActivityListener listener = CreateProducerActivityListener(
            activities,
            a => a.OperationName == $"send {endpointName}");

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "w1-pipe-app");
            cfg.AddSendFilter<HeaderInjectingSendFilter>();
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        OutgoingMessagePipeline pipeline = sp.GetRequiredService<OutgoingMessagePipeline>();

        var sendContext = new SendContext<W1Command>(new W1Command("hello"));
        PreparedOutgoingMessage? captured = null;

        await pipeline.ExecuteSingleAsync(
            sendContext.Message,
            sendContext,
            OutgoingDispatchSpec.Send(endpointName),
            state: "terminal-marker",
            (prepared, state, _) =>
            {
                Assert.AreEqual("terminal-marker", state);
                captured = prepared;
                return Task.CompletedTask;
            },
            TestContext.CancellationToken);

        Assert.IsNotNull(captured);
        PreparedOutgoingMessage prepared = captured.Value;
        Assert.AreEqual("filter-applied", prepared.Envelope.Headers["x-w1-filter"]);
        Assert.IsGreaterThan(0, prepared.EnvelopeBytes.Length);

        Activity activity = activities.Single();
        Assert.AreEqual(activity.Id, prepared.Envelope.Headers[ServiceBrokerHeaders.TraceParent]);
        Assert.AreEqual(
            prepared.EnvelopeBytes.Length,
            activity.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize));
    }

    [TestMethod]
    public async Task OutgoingMessagePipeline_ExecuteSingleAsync_StartProduceActivityFalse_SuppressesProducerActivity()
    {
        const string suppressUrn = "urn:message:w1:suppress-reply:v1";
        var sendContext = new SendContext<W1SuppressReply>(new W1SuppressReply("ok"));
        string messageIdText = sendContext.MessageId.ToString();
        var activities = new ConcurrentQueue<Activity>();
        using ActivityListener listener = CreateProducerActivityListener(
            activities,
            a => a.OperationName.Contains(suppressUrn, StringComparison.Ordinal)
                || string.Equals(a.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingMessageId) as string, messageIdText, StringComparison.Ordinal));

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(o => o.ApplicationName = "w1-resp-app"));

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using AsyncServiceScope scope = sp.CreateAsyncScope();
        OutgoingMessagePipeline pipeline = sp.GetRequiredService<OutgoingMessagePipeline>();

        PreparedOutgoingMessage? captured = null;

        await pipeline.ExecuteSingleAsync(
            sendContext.Message,
            sendContext,
            OutgoingDispatchSpec.Response("//servicebroker.net/services/caller", scope.ServiceProvider),
            state: 42,
            (prepared, state, _) =>
            {
                Assert.AreEqual(42, state);
                captured = prepared;
                return Task.CompletedTask;
            },
            TestContext.CancellationToken);

        Assert.IsNotNull(captured);
        Assert.IsEmpty(activities, "Response dispatch must suppress Producer Activity when StartProduceActivity is false.");
        Assert.IsFalse(captured.Value.Envelope.Headers.ContainsKey(ServiceBrokerHeaders.TraceParent));
        Assert.AreEqual(
            ServiceBrokerHeaders.MessageKinds.Response,
            captured.Value.Envelope.Headers[ServiceBrokerHeaders.MessageKind]);
        Assert.AreEqual("//servicebroker.net/services/caller", captured.Value.Envelope.DestinationService);
    }

    [TestMethod]
    public async Task OutgoingMessagePipeline_ExecuteSingleWithResultAsync_ReturnsResultAndThrowsOnShortCircuit()
    {
        const string requestEndpoint = "w1-result-req-ep";
        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(o => o.ApplicationName = "w1-result-app"));

        await using ServiceProvider sp = services.BuildServiceProvider();
        OutgoingMessagePipeline pipeline = sp.GetRequiredService<OutgoingMessagePipeline>();

        var sendContext = new SendContext<W1Request>(new W1Request("q1"));
        string result = await pipeline.ExecuteSingleWithResultAsync(
            sendContext.Message,
            sendContext,
            OutgoingDispatchSpec.Request(requestEndpoint),
            state: "req-state",
            static (prepared, state, _) => Task.FromResult($"{state}:{prepared.Envelope.MessageId}"),
            "Request send filter short-circuited.",
            TestContext.CancellationToken);

        Assert.StartsWith("req-state:", result, StringComparison.Ordinal);

        // Short-circuiting send filter must throw exact InvalidOperationException without invoking terminal.
        var shortServices = new ServiceCollection();
        shortServices.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        shortServices.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "w1-short-app");
            cfg.AddSendFilter<ShortCircuitSendFilter>();
        });

        await using ServiceProvider shortSp = shortServices.BuildServiceProvider();
        OutgoingMessagePipeline shortPipeline = shortSp.GetRequiredService<OutgoingMessagePipeline>();
        const string expectedError = "Exact short-circuit diagnostic message.";
        bool terminalInvoked = false;

        InvalidOperationException ex = await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            shortPipeline.ExecuteSingleWithResultAsync(
                new W1Request("q2"),
                new SendContext<W1Request>(new W1Request("q2")),
                OutgoingDispatchSpec.Request(requestEndpoint),
                state: 1,
                (_, _, _) =>
                {
                    terminalInvoked = true;
                    return Task.FromResult("unreachable");
                },
                expectedError,
                TestContext.CancellationToken));

        Assert.AreEqual(expectedError, ex.Message);
        Assert.IsFalse(terminalInvoked);
    }

    [TestMethod]
    public async Task OutgoingMessagePipeline_ExecuteBatchAsync_EmptySequenceSkipsScopeRegistryActivityAndTransport()
    {
        const string endpointName = "w1-empty-batch-ep";
        var activities = new ConcurrentQueue<Activity>();
        using ActivityListener listener = CreateProducerActivityListener(
            activities,
            a => a.OperationName.Contains(endpointName, StringComparison.Ordinal)
                || a.OperationName.Contains("system:object", StringComparison.Ordinal));

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(o => o.ApplicationName = "w1-empty-batch-app"));

        await using ServiceProvider sp = services.BuildServiceProvider();
        OutgoingMessagePipeline pipeline = sp.GetRequiredService<OutgoingMessagePipeline>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        bool transportInvoked = false;

        await pipeline.ExecuteBatchAsync(
            Array.Empty<object>(),
            static msg => new SendContext<object>(msg),
            OutgoingDispatchSpec.Send(endpointName),
            state: 0,
            (_, _, _, _) =>
            {
                transportInvoked = true;
                return Task.CompletedTask;
            },
            TestContext.CancellationToken);

        Assert.IsFalse(transportInvoked);
        Assert.IsEmpty(activities);
        string objectUrn = new DefaultMessageTypeNameFormatter().FormatMessageType(typeof(object));
        Assert.IsFalse(registry.TryGetClrType(objectUrn, out _));
    }

    [TestMethod]
    public async Task RequestClientFactory_MergesRegistrationDefaultsOverridesAndFallbackTimeout()
    {
        var transport = new RecordingTransport();
        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        MessageEnvelope replyEnv = serializer.CreateEnvelope(new W1Reply("ok"), registry, "svc");
        ReadOnlyMemory<byte> replyBytes = serializer.SerializeEnvelope(replyEnv);
        transport.NextRequestResponse = new BrokerRequestTransportResponse(false, replyBytes);

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "w1-req-factory-app";
                o.DefaultRequestTimeout = TimeSpan.FromSeconds(22);
            });
            cfg.AddRequestClient<W1Request>("registered-ep", TimeSpan.FromSeconds(11));
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        RequestClientFactory factory = sp.GetRequiredService<RequestClientFactory>();

        // 1. Registered defaults used when no explicit endpoint or timeout passed.
        IRequestClient<W1Request> defaultClient = factory.Create<W1Request>();
        _ = await defaultClient.GetResponseAsync<W1Reply>(new W1Request("1"), TestContext.CancellationToken);
        Assert.AreEqual("registered-ep", transport.RequestCalls[0].DestinationEndpoint);
        Assert.AreEqual(TimeSpan.FromSeconds(11), transport.RequestCalls[0].Timeout);

        // 2. Explicit endpoint & timeout override registered defaults.
        IRequestClient<W1Request> overrideClient = factory.Create<W1Request>("override-ep", TimeSpan.FromSeconds(5));
        _ = await overrideClient.GetResponseAsync<W1Reply>(new W1Request("2"), TestContext.CancellationToken);
        Assert.AreEqual("override-ep", transport.RequestCalls[1].DestinationEndpoint);
        Assert.AreEqual(TimeSpan.FromSeconds(5), transport.RequestCalls[1].Timeout);

        // 3. Unregistered request type falls back to Options.DefaultRequestTimeout.
        IRequestClient<W1UnregisteredRequest> fallbackClient = factory.Create<W1UnregisteredRequest>("ad-hoc-ep");
        _ = await fallbackClient.GetResponseAsync<W1Reply>(new W1UnregisteredRequest("3"), TestContext.CancellationToken);
        Assert.AreEqual("ad-hoc-ep", transport.RequestCalls[2].DestinationEndpoint);
        Assert.AreEqual(TimeSpan.FromSeconds(22), transport.RequestCalls[2].Timeout);
    }

    [TestMethod]
    public void MessageEnvelopeMatcher_MatchesPrimaryAndPolymorphicOrdinallyAndGuardsNullOrWhitespace()
    {
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.NewGuid(),
            MessageType = "urn:message:w1:concrete:v1",
            MessageTypes = ["urn:message:w1:concrete:v1", "urn:message:w1:iface:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "src",
            Payload = JsonSerializer.SerializeToElement(new { }),
        };

        Assert.IsTrue(MessageEnvelopeMatcher.MatchesMessageType(envelope, "urn:message:w1:concrete:v1"));
        Assert.IsTrue(MessageEnvelopeMatcher.MatchesMessageType(envelope, "urn:message:w1:iface:v1"));
        Assert.IsFalse(MessageEnvelopeMatcher.MatchesMessageType(envelope, "URN:MESSAGE:W1:CONCRETE:V1"));
        Assert.IsFalse(MessageEnvelopeMatcher.MatchesMessageType(envelope, "urn:message:w1:other:v1"));

        Assert.ThrowsExactly<ArgumentNullException>(() =>
            MessageEnvelopeMatcher.MatchesMessageType(null!, "urn:message:w1:concrete:v1"));
        Assert.ThrowsExactly<ArgumentNullException>(() =>
            MessageEnvelopeMatcher.MatchesMessageType(envelope, null!));
        Assert.ThrowsExactly<ArgumentException>(() =>
            MessageEnvelopeMatcher.MatchesMessageType(envelope, "   "));
    }

    [TestMethod]
    public void RuntimeConstructors_GuardRequiredDependencies()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(o => o.ApplicationName = "w1-guards-app"));

        using ServiceProvider sp = services.BuildServiceProvider();
        IServiceScopeFactory scopeFactory = sp.GetRequiredService<IServiceScopeFactory>();
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
        IBrokerGrpcTransport transport = sp.GetRequiredService<IBrokerGrpcTransport>();
        OutgoingMessagePipeline pipeline = sp.GetRequiredService<OutgoingMessagePipeline>();
        RequestClientFactory reqFactory = sp.GetRequiredService<RequestClientFactory>();
        IScopedClientDispatcher dispatcher = sp.GetRequiredService<IScopedClientDispatcher>();
        var accessor = new ConsumeContextAccessor();
        var buffer = new AtomicOutgoingBuffer(config.Options.MaxBatchPayloadBytes);
        MessageEnvelope envelope = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new W1Command("x"), registry, "src");
        var receiveInfo = new ServiceBrokerReceiveInfo("d1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30));

        // OutgoingMessagePipeline
        Assert.ThrowsExactly<ArgumentNullException>(() => new OutgoingMessagePipeline(null!, config, registry, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new OutgoingMessagePipeline(scopeFactory, null!, registry, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new OutgoingMessagePipeline(scopeFactory, config, null!, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new OutgoingMessagePipeline(scopeFactory, config, registry, null!));

        // RequestClientFactory
        Assert.ThrowsExactly<ArgumentNullException>(() => new RequestClientFactory(null!, pipeline, config, registry, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new RequestClientFactory(transport, null!, config, registry, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new RequestClientFactory(transport, pipeline, null!, registry, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new RequestClientFactory(transport, pipeline, config, null!, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new RequestClientFactory(transport, pipeline, config, registry, null!));

        // BrokerSendEndpoint
        Assert.ThrowsExactly<ArgumentNullException>(() => new BrokerSendEndpoint(null!, transport, pipeline));
        Assert.ThrowsExactly<ArgumentException>(() => new BrokerSendEndpoint(" ", transport, pipeline));
        Assert.ThrowsExactly<ArgumentNullException>(() => new BrokerSendEndpoint("ep", null!, pipeline));
        Assert.ThrowsExactly<ArgumentNullException>(() => new BrokerSendEndpoint("ep", transport, null!));

        // OutgoingMessageDispatcher
        Assert.ThrowsExactly<ArgumentNullException>(() => new OutgoingMessageDispatcher(null!, pipeline));
        Assert.ThrowsExactly<ArgumentNullException>(() => new OutgoingMessageDispatcher(transport, null!));

        // ClientBus
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientBus(null!, reqFactory));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientBus(dispatcher, null!));

        // ScopedRequestClient<T>
        Assert.ThrowsExactly<ArgumentNullException>(() => new ScopedRequestClient<W1Request>(null!, accessor, reqFactory));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ScopedRequestClient<W1Request>(sp, null!, reqFactory));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ScopedRequestClient<W1Request>(sp, accessor, null!));

        // ClientRequestClient<T>
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientRequestClient<W1Request>("ep", TimeSpan.FromSeconds(5), null!, pipeline, registry, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientRequestClient<W1Request>("ep", TimeSpan.FromSeconds(5), transport, null!, registry, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientRequestClient<W1Request>("ep", TimeSpan.FromSeconds(5), transport, pipeline, null!, serializer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientRequestClient<W1Request>("ep", TimeSpan.FromSeconds(5), transport, pipeline, registry, null!));

        // ClientConsumeContext<T>
        var validCtx = new ClientConsumeContext<W1Command>(new W1Command("x"), envelope, receiveInfo, sp, pipeline, buffer, expectsResponse: false, TestContext.CancellationToken);
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientConsumeContext<W1Command>(null!, envelope, receiveInfo, sp, pipeline, buffer, false, TestContext.CancellationToken));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientConsumeContext<W1Command>(new W1Command("x"), null!, receiveInfo, sp, pipeline, buffer, false, TestContext.CancellationToken));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientConsumeContext<W1Command>(new W1Command("x"), envelope, null!, sp, pipeline, buffer, false, TestContext.CancellationToken));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientConsumeContext<W1Command>(new W1Command("x"), envelope, receiveInfo, null!, pipeline, buffer, false, TestContext.CancellationToken));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientConsumeContext<W1Command>(new W1Command("x"), envelope, receiveInfo, sp, null!, buffer, false, TestContext.CancellationToken));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ClientConsumeContext<W1Command>(new W1Command("x"), envelope, receiveInfo, sp, pipeline, null!, false, TestContext.CancellationToken));

        // BufferedSendEndpoint
        Assert.ThrowsExactly<ArgumentNullException>(() => new BufferedSendEndpoint(null!, validCtx, sp, pipeline, buffer));
        Assert.ThrowsExactly<ArgumentException>(() => new BufferedSendEndpoint("  ", validCtx, sp, pipeline, buffer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new BufferedSendEndpoint("ep", null!, sp, pipeline, buffer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new BufferedSendEndpoint("ep", validCtx, null!, pipeline, buffer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new BufferedSendEndpoint("ep", validCtx, sp, null!, buffer));
        Assert.ThrowsExactly<ArgumentNullException>(() => new BufferedSendEndpoint("ep", validCtx, sp, pipeline, null!));

        // OutgoingDispatchSpec factories
        Assert.ThrowsExactly<ArgumentException>(() => OutgoingDispatchSpec.Send(" "));
        Assert.ThrowsExactly<ArgumentNullException>(() => OutgoingDispatchSpec.Response("//svc", null!));

        // MessageDispatcher (all 6 required dependencies)
        MessageUpcasterPipeline upcasterPipeline = sp.GetRequiredService<MessageUpcasterPipeline>();
        Assert.ThrowsExactly<ArgumentNullException>(() => new MessageDispatcher(null!, config, registry, serializer, upcasterPipeline, NullLogger<MessageDispatcher>.Instance));
        Assert.ThrowsExactly<ArgumentNullException>(() => new MessageDispatcher(scopeFactory, null!, registry, serializer, upcasterPipeline, NullLogger<MessageDispatcher>.Instance));
        Assert.ThrowsExactly<ArgumentNullException>(() => new MessageDispatcher(scopeFactory, config, null!, serializer, upcasterPipeline, NullLogger<MessageDispatcher>.Instance));
        Assert.ThrowsExactly<ArgumentNullException>(() => new MessageDispatcher(scopeFactory, config, registry, null!, upcasterPipeline, NullLogger<MessageDispatcher>.Instance));
        Assert.ThrowsExactly<ArgumentNullException>(() => new MessageDispatcher(scopeFactory, config, registry, serializer, null!, NullLogger<MessageDispatcher>.Instance));
        Assert.ThrowsExactly<ArgumentNullException>(() => new MessageDispatcher(scopeFactory, config, registry, serializer, upcasterPipeline, null!));
    }

    [TestMethod]
    public void DeliverySettlementRequest_StaticFactories_PopulateExpectedFieldsGuardDeliveryIdAndPreservePositionalCtor()
    {
        OutgoingTransportMessage sendMsg = new("ep-a", null, ["urn:message:w2:a:v1"], new byte[] { 1, 2 });
        OutgoingTransportMessage pubMsg = new(string.Empty, null, ["urn:message:w2:b:v1"], new byte[] { 3 });
        ReadOnlyMemory<byte> replyBytes = new byte[] { 4, 5 };

        DeliverySettlementRequest ack = DeliverySettlementRequest.Ack("del-ack", [sendMsg], [pubMsg], replyBytes);
        Assert.IsTrue(ack.IsAck);
        Assert.AreEqual("del-ack", ack.DeliveryId);
        Assert.HasCount(1, ack.DownstreamSends!);
        Assert.HasCount(1, ack.DownstreamPublishes!);
        Assert.IsTrue(ack.ResponseEnvelopeBytes.HasValue);

        DeliverySettlementRequest discard = DeliverySettlementRequest.Discard("del-disc");
        Assert.IsFalse(discard.IsAck);
        Assert.AreEqual(ClientNackAction.Discard, discard.NackAction);
        Assert.AreEqual("del-disc", discard.DeliveryId);

        DeliverySettlementRequest delayed = DeliverySettlementRequest.DelayedRedelivery(
            "del-delay",
            delaySeconds: 15,
            exceptionType: "System.TimeoutException",
            faultMessage: "Timed out",
            retryAttempts: 3);
        Assert.IsFalse(delayed.IsAck);
        Assert.AreEqual(ClientNackAction.DelayedRedelivery, delayed.NackAction);
        Assert.AreEqual(15, delayed.DelaySeconds);
        Assert.AreEqual("System.TimeoutException", delayed.ExceptionType);
        Assert.AreEqual("Timed out", delayed.FaultMessage);
        Assert.AreEqual(3, delayed.RetryAttempts);

        DeliverySettlementRequest dlq = DeliverySettlementRequest.DeadLetter(
            "del-dlq",
            DeadLetterReason.RetryExhausted,
            exceptionType: "System.InvalidOperationException",
            faultMessage: "Exhausted",
            stackTrace: "at Foo()",
            retryAttempts: 2);
        Assert.IsFalse(dlq.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, dlq.NackAction);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, dlq.DeadLetterReason);
        Assert.AreEqual("System.InvalidOperationException", dlq.ExceptionType);
        Assert.AreEqual("Exhausted", dlq.FaultMessage);
        Assert.AreEqual("at Foo()", dlq.StackTrace);
        Assert.AreEqual(2, dlq.RetryAttempts);

        DeliverySettlementRequest fault = DeliverySettlementRequest.RequestFault(
            "del-fault",
            exceptionType: "System.ArgumentException",
            faultMessage: "Bad arg",
            stackTrace: "at Bar()",
            retryAttempts: 1,
            faultErrorCode: "ERR_BAD");
        Assert.IsFalse(fault.IsAck);
        Assert.AreEqual(ClientNackAction.RequestFault, fault.NackAction);
        Assert.AreEqual("System.ArgumentException", fault.ExceptionType);
        Assert.AreEqual("Bad arg", fault.FaultMessage);
        Assert.AreEqual("at Bar()", fault.StackTrace);
        Assert.AreEqual(1, fault.RetryAttempts);
        Assert.AreEqual("ERR_BAD", fault.FaultErrorCode);

        // Positional constructor remains intact for wire-level ClientNackAction.Unspecified tests.
        var unspecified = new DeliverySettlementRequest("del-unspec", IsAck: false, NackAction: ClientNackAction.Unspecified);
        Assert.AreEqual(ClientNackAction.Unspecified, unspecified.NackAction);

        // Null/whitespace deliveryId validation on all five factories.
        Assert.ThrowsExactly<ArgumentNullException>(() => DeliverySettlementRequest.Ack(null!));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementRequest.Ack("   "));
        Assert.ThrowsExactly<ArgumentNullException>(() => DeliverySettlementRequest.Discard(null!));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementRequest.Discard(string.Empty));
        Assert.ThrowsExactly<ArgumentNullException>(() => DeliverySettlementRequest.DelayedRedelivery(null!, 5));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementRequest.DelayedRedelivery(" ", 5));
        Assert.ThrowsExactly<ArgumentNullException>(() => DeliverySettlementRequest.DeadLetter(null!, DeadLetterReason.NonRetryableException));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementRequest.DeadLetter("\t", DeadLetterReason.NonRetryableException));
        Assert.ThrowsExactly<ArgumentNullException>(() => DeliverySettlementRequest.RequestFault(null!));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementRequest.RequestFault(""));
    }

    [TestMethod]
    public void DeliverySettlementFactory_CreateExpiredAndUnhandledMessage_MapsPoliciesAndValidatesInputs()
    {
        Guid msgId = Guid.CreateVersion7();
        DateTimeOffset expiresAt = new(2026, 12, 15, 12, 0, 0, TimeSpan.Zero);

        (DeliverySettlementRequest expDlq, string expDlqOutcome) = DeliverySettlementFactory.CreateExpiredMessage(
            "del-exp-dlq",
            msgId,
            expiresAt,
            ExpiredMessagePolicy.MoveToDeadLetter);
        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.ExpiredDeadLetter, expDlqOutcome);
        Assert.AreEqual(ClientNackAction.DeadLetter, expDlq.NackAction);
        Assert.AreEqual(DeadLetterReason.MessageExpired, expDlq.DeadLetterReason);
        Assert.AreEqual(typeof(TimeoutException).FullName, expDlq.ExceptionType);
        Assert.Contains(msgId.ToString(), expDlq.FaultMessage!, StringComparison.Ordinal);

        (DeliverySettlementRequest expDiscard, string expDiscardOutcome) = DeliverySettlementFactory.CreateExpiredMessage(
            "del-exp-disc",
            msgId,
            expiresAt,
            ExpiredMessagePolicy.Discard);
        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.ExpiredDiscard, expDiscardOutcome);
        Assert.AreEqual(ClientNackAction.Discard, expDiscard.NackAction);

        (DeliverySettlementRequest unhLogDiscard, string unhLogOutcome) = DeliverySettlementFactory.CreateUnhandledMessage(
            "del-unh-1",
            "ep-orders",
            "urn:message:orders:unknown:v1",
            UnhandledMessagePolicy.LogAndDiscard);
        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.Discard, unhLogOutcome);
        Assert.AreEqual(ClientNackAction.Discard, unhLogDiscard.NackAction);

        (DeliverySettlementRequest unhDiscard, string unhDiscardOutcome) = DeliverySettlementFactory.CreateUnhandledMessage(
            "del-unh-2",
            "ep-orders",
            "urn:message:orders:unknown:v1",
            UnhandledMessagePolicy.Discard);
        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.Discard, unhDiscardOutcome);
        Assert.AreEqual(ClientNackAction.Discard, unhDiscard.NackAction);

        (DeliverySettlementRequest unhDlq, string unhDlqOutcome) = DeliverySettlementFactory.CreateUnhandledMessage(
            "del-unh-3",
            "ep-orders",
            "urn:message:orders:unknown:v1",
            UnhandledMessagePolicy.MoveToDeadLetter);
        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.DeadLetter, unhDlqOutcome);
        Assert.AreEqual(ClientNackAction.DeadLetter, unhDlq.NackAction);
        Assert.AreEqual(DeadLetterReason.UnhandledMessageType, unhDlq.DeadLetterReason);
        Assert.AreEqual(typeof(InvalidOperationException).FullName, unhDlq.ExceptionType);
        Assert.Contains("ep-orders", unhDlq.FaultMessage!, StringComparison.Ordinal);
        Assert.Contains("urn:message:orders:unknown:v1", unhDlq.FaultMessage!, StringComparison.Ordinal);

        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementFactory.CreateExpiredMessage(" ", msgId, expiresAt, ExpiredMessagePolicy.Discard));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementFactory.CreateUnhandledMessage(" ", "ep", "urn:x", UnhandledMessagePolicy.Discard));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementFactory.CreateUnhandledMessage("del", " ", "urn:x", UnhandledMessagePolicy.Discard));
        Assert.ThrowsExactly<ArgumentException>(() => DeliverySettlementFactory.CreateUnhandledMessage("del", "ep", " ", UnhandledMessagePolicy.Discard));
    }

    [TestMethod]
    public async Task MessageDispatcher_DispatchAsync_GuardsNullArguments()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "w2-dispatch-guards");
            cfg.ReceiveEndpoint("w2-ep", ep => ep.ConfigureConsumer<W2SucceedingConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        ClientEndpointRegistration endpoint = sp.GetRequiredService<ClientConfigurationSnapshot>().Endpoints[0];
        var delivery = new ReceivedClientDelivery(
            "del-guard",
            ReadOnlyMemory<byte>.Empty,
            new ServiceBrokerReceiveInfo("del-guard", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(() =>
            dispatcher.DispatchAsync(null!, delivery, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentNullException>(() =>
            dispatcher.DispatchAsync(endpoint, null!, TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task MessageDispatcher_DisposesAttemptDiScopeBeforeTier1RetryBackoffDelayBegins()
    {
        var timeline = new List<string>();
        var recordingTime = new RecordingTimeProvider(timeline);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddSingleton(timeline);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "w2-scope-order");
            cfg.ReceiveEndpoint("w2-scope-ep", ep =>
            {
                ep.UseImmediateRetry(r => r.Interval(1, TimeSpan.FromMilliseconds(250)));
                ep.ConfigureConsumer<W2FailOnceThenSucceedConsumer>();
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        var trackingScopeFactory = new TimelineScopeFactory(sp.GetRequiredService<IServiceScopeFactory>(), timeline);
        var dispatcher = new MessageDispatcher(
            trackingScopeFactory,
            sp.GetRequiredService<ClientConfigurationSnapshot>(),
            sp.GetRequiredService<MessageTypeRegistry>(),
            sp.GetRequiredService<IMessageSerializer>(),
            sp.GetRequiredService<MessageUpcasterPipeline>(),
            NullLogger<MessageDispatcher>.Instance,
            recordingTime);

        ClientEndpointRegistration endpoint = sp.GetRequiredService<ClientConfigurationSnapshot>().Endpoints[0];
        IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReceivedClientDelivery delivery = CreateDelivery(serializer, registry, new W2Command("retry-me"));

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(endpoint, delivery, TestContext.CancellationToken);

        Assert.IsTrue(settlement.IsAck);
        CollectionAssert.AreEqual(ExpectedScopeDisposalTimeline, timeline);
    }

    [TestMethod]
    public async Task MessageDispatcher_ConsumerInternalOperationCanceledException_IsTreatedAsFailureNotCancellation()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "w2-internal-oce");
            cfg.ReceiveEndpoint("w2-oce-ep", ep =>
            {
                ep.UseImmediateRetry(r => r.Immediate(1));
                ep.ConfigureConsumer<W2InternalCancelingConsumer>();
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        ClientEndpointRegistration endpoint = sp.GetRequiredService<ClientConfigurationSnapshot>().Endpoints[0];
        IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReceivedClientDelivery delivery = CreateDelivery(serializer, registry, new W2Command("internal-cancel"));

        // Caller cancellationToken is NOT canceled, so consumer-thrown OperationCanceledException must be retried and settled as DLQ.
        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(endpoint, delivery, TestContext.CancellationToken);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, settlement.NackAction);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, settlement.DeadLetterReason);
        Assert.AreEqual(typeof(OperationCanceledException).FullName, settlement.ExceptionType);
        Assert.AreEqual(1, settlement.RetryAttempts);
    }

    [TestMethod]
    public void ArchitectureAndDiRegistration_PreserveSlimConstructorsAndConcreteClientBusDescriptor()
    {
        ConstructorInfo clientBusCtor = typeof(ClientBus).GetConstructors(BindingFlags.Public | BindingFlags.Instance).Single();
        ParameterInfo[] clientBusParams = clientBusCtor.GetParameters();
        Assert.HasCount(3, clientBusParams);
        Assert.AreEqual(typeof(IScopedClientDispatcher), clientBusParams[0].ParameterType);
        Assert.AreEqual(typeof(RequestClientFactory), clientBusParams[1].ParameterType);
        Assert.AreEqual(typeof(BrokerObserverRegistry), clientBusParams[2].ParameterType);
        Assert.IsTrue(clientBusParams[2].IsOptional);

        ConstructorInfo scopedReqCtor = typeof(ScopedRequestClient<>).GetConstructors(BindingFlags.Public | BindingFlags.Instance).Single();
        ParameterInfo[] scopedReqParams = scopedReqCtor.GetParameters();
        Assert.HasCount(3, scopedReqParams);
        Assert.AreEqual(typeof(IServiceProvider), scopedReqParams[0].ParameterType);
        Assert.AreEqual(typeof(ConsumeContextAccessor), scopedReqParams[1].ParameterType);
        Assert.AreEqual(typeof(RequestClientFactory), scopedReqParams[2].ParameterType);

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingTransport());
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(o => o.ApplicationName = "w1-di-arch-app"));

        ServiceDescriptor busDescriptor = services.Single(static d => d.ServiceType == typeof(IBus));
        Assert.AreEqual(ServiceLifetime.Singleton, busDescriptor.Lifetime);
        Assert.AreEqual(typeof(ClientBus), busDescriptor.ImplementationType);

        ServiceDescriptor pipelineDescriptor = services.Single(static d => d.ServiceType == typeof(OutgoingMessagePipeline));
        Assert.AreEqual(ServiceLifetime.Singleton, pipelineDescriptor.Lifetime);

        ServiceDescriptor factoryDescriptor = services.Single(static d => d.ServiceType == typeof(RequestClientFactory));
        Assert.AreEqual(ServiceLifetime.Singleton, factoryDescriptor.Lifetime);

        Assert.IsNull(
            typeof(ClientBus).Assembly.GetType("ServiceBroker.Net.Client.Runtime.GrpcSendEndpoint"),
            "GrpcSendEndpoint must be deleted and replaced by BrokerSendEndpoint.");
    }

    private static ActivityListener CreateProducerActivityListener(
        ConcurrentQueue<Activity> captured,
        Func<Activity, bool> filter)
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => string.Equals(source.Name, ServiceBrokerDiagnostics.ActivitySourceName, StringComparison.Ordinal),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (activity.Kind == ActivityKind.Producer && filter(activity))
                {
                    captured.Enqueue(activity);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private sealed record W1Command(string Text);
    private sealed record W1Request(string Text);
    private sealed record W1UnregisteredRequest(string Text);
    private sealed record W1Reply(string Text);

    [MessageType("urn:message:w1:suppress-reply:v1")]
    private sealed record W1SuppressReply(string Text);

    private sealed class HeaderInjectingSendFilter : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            context.Headers["x-w1-filter"] = "filter-applied";
            return next(context, cancellationToken);
        }
    }

    private sealed class ShortCircuitSendFilter : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class RecordingTransport : IBrokerGrpcTransport
    {
        public BrokerRequestTransportResponse? NextRequestResponse { get; set; }
        public List<(string? DestinationEndpoint, TimeSpan Timeout)> RequestCalls { get; } = [];

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(1);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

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
            RequestCalls.Add((destinationEndpoint, timeout));
            return Task.FromResult(NextRequestResponse ?? throw new InvalidOperationException("No NextRequestResponse configured."));
        }

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static ReceivedClientDelivery CreateDelivery<TMessage>(
        IMessageSerializer serializer,
        MessageTypeRegistry registry,
        TMessage message)
        where TMessage : class
    {
        MessageEnvelope envelope = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(message, registry, "caller");
        ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);
        return new ReceivedClientDelivery(
            "del-w2",
            bytes,
            new ServiceBrokerReceiveInfo(
                "del-w2",
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                "//servicebroker.net/services/w2-ep",
                "//servicebroker.net/v1/contracts/messaging",
                0,
                0,
                DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);
    }

    private sealed record W2Command(string Text);

    private sealed class W2SucceedingConsumer : IConsumer<W2Command>
    {
        public Task ConsumeAsync(ConsumeContext<W2Command> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class W2FailOnceThenSucceedConsumer(List<string> timeline) : IConsumer<W2Command>
    {
        public Task ConsumeAsync(ConsumeContext<W2Command> context, CancellationToken cancellationToken = default)
        {
            int attempt = context.BrokerInfo.RetryAttempt + 1;
            timeline.Add($"ConsumerAttempt:{attempt}");
            if (attempt == 1)
            {
                throw new InvalidOperationException("Transient failure on attempt 1.");
            }

            return Task.CompletedTask;
        }
    }

    private sealed class W2InternalCancelingConsumer : IConsumer<W2Command>
    {
        public Task ConsumeAsync(ConsumeContext<W2Command> context, CancellationToken cancellationToken = default)
        {
            using var localCts = new CancellationTokenSource();
            localCts.Cancel();
            throw new OperationCanceledException("Consumer-internal cancellation.", localCts.Token);
        }
    }

    private sealed class TimelineScopeFactory(IServiceScopeFactory inner, List<string> timeline) : IServiceScopeFactory
    {
        private int _counter;

        public IServiceScope CreateScope()
        {
            int id = Interlocked.Increment(ref _counter);
            timeline.Add($"ScopeCreated:{id}");
            return new TimelineScope(inner.CreateScope(), id, timeline);
        }

        private sealed class TimelineScope(IServiceScope innerScope, int id, List<string> timeline) : IServiceScope, IAsyncDisposable
        {
            public IServiceProvider ServiceProvider => innerScope.ServiceProvider;

            public void Dispose()
            {
                timeline.Add($"ScopeDisposed:{id}");
                innerScope.Dispose();
            }

            public async ValueTask DisposeAsync()
            {
                timeline.Add($"ScopeDisposed:{id}");
                if (innerScope is IAsyncDisposable asyncDisposable)
                {
                    await asyncDisposable.DisposeAsync().ConfigureAwait(false);
                }
                else
                {
                    innerScope.Dispose();
                }
            }
        }
    }

    private sealed class RecordingTimeProvider(List<string> timeline) : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            timeline.Add($"RetryDelayStarted:{(int)dueTime.TotalMilliseconds}ms");
            ThreadPool.QueueUserWorkItem(static tuple => tuple.callback(tuple.state), (callback, state), preferLocal: false);
            return NoOpTimer.Instance;
        }

        private sealed class NoOpTimer : ITimer
        {
            public static readonly NoOpTimer Instance = new();
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;
            public void Dispose() { }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
