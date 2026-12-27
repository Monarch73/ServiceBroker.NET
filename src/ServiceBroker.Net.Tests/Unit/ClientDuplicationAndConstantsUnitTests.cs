using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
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
/// Unit tests for Wave 2B Client deduplication (<see cref="OutgoingMessagePipeline"/>,
/// <see cref="PolymorphicPayloadDeserializer"/>, <see cref="FilterPipelineExecutor"/>),
/// expanded <see cref="ServiceBrokerClientDefaults"/>, and additive keep-alive options.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientDuplicationAndConstantsUnitTests
{
    private static readonly string[] ExpectedFilterExecutionOrder =
    [
        "send:1:enter", "send:2:enter", "send:terminal", "send:2:exit", "send:1:exit",
        "pub:1:enter", "pub:2:enter", "pub:terminal", "pub:2:exit", "pub:1:exit",
        "consume:1:enter", "consume:2:enter", "consume:terminal", "consume:2:exit", "consume:1:exit",
    ];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void ServiceBrokerClientDefaultsAndOptions_ExposeExpectedValuesAndValidateKeepAliveBounds()
    {
        Assert.AreEqual(new Uri("http://localhost:5001"), ServiceBrokerClientDefaults.DefaultServiceAddress);
        Assert.AreEqual(4 * 1024 * 1024, ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes);
        PropertyInfo? maxMsgProp = typeof(ServiceBrokerClientDefaults).GetProperty(
            nameof(ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes),
            BindingFlags.Public | BindingFlags.Static);
        Assert.IsNotNull(maxMsgProp, "DefaultMaxMessageSizeBytes must remain a public static property for binary compatibility.");

        var options = new ServiceBrokerClientOptions();
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultMaxBatchPayloadBytes, options.MaxBatchPayloadBytes);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes, options.MaxMessageSizeBytes);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultRequestTimeout, options.DefaultRequestTimeout);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultShutdownTimeout, options.ShutdownTimeout);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultDeliveryLeaseHeartbeatInterval, options.DeliveryLeaseHeartbeatInterval);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultReconnectMinDelay, options.ReconnectMinDelay);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultReconnectMaxDelay, options.ReconnectMaxDelay);
        Assert.AreEqual(TimeSpan.FromSeconds(60), options.GrpcKeepAlivePingDelay);
        Assert.AreEqual(TimeSpan.FromSeconds(30), options.GrpcKeepAlivePingTimeout);
        Assert.AreEqual("servicebroker-client", ServiceBrokerClientDefaults.DefaultApplicationName);
        Assert.AreEqual("servicebroker-client", ServiceBrokerClientDefaults.DefaultHealthCheckName);
        Assert.AreEqual(1, ServiceBrokerClientDefaults.DefaultConcurrencyLimit);
        Assert.AreEqual(1, ServiceBrokerClientDefaults.DefaultReceiveBatchSize);
        Assert.AreEqual(TimeSpan.FromSeconds(5), ServiceBrokerClientDefaults.DefaultReceiveWaitTimeout);
        Assert.AreEqual(3, ServiceBrokerClientDefaults.DefaultPoisonRollbackThreshold);
        Assert.AreEqual(1_000, ServiceBrokerClientDefaults.MaxReceiveBatchSize);
        Assert.AreEqual(5, ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit);
        Assert.AreEqual(4, ServiceBrokerClientDefaults.MaxPoisonRollbackThreshold);
        Assert.AreEqual(TimeSpan.FromSeconds(1), ServiceBrokerClientDefaults.MinDelayedRedeliveryInterval);
        Assert.AreEqual(1, ServiceBrokerClientDefaults.MinDelayedRedeliverySeconds);
        Assert.AreEqual(TimeSpan.FromSeconds(60), ServiceBrokerClientDefaults.DefaultGrpcKeepAlivePingDelay);
        Assert.AreEqual(TimeSpan.FromSeconds(30), ServiceBrokerClientDefaults.DefaultGrpcKeepAlivePingTimeout);
        Assert.IsGreaterThan(0, ServiceBrokerClientDefaults.GrpcFramingHeadroomBytes);
        Assert.AreEqual(256 * 1024, (int)typeof(ServiceBrokerClientDefaults).GetField(nameof(ServiceBrokerClientDefaults.GrpcFramingHeadroomBytes))!.GetRawConstantValue()!);
        Assert.AreEqual(16 * 1024 * 1024, (int)typeof(ServiceBrokerClientDefaults).GetField(nameof(ServiceBrokerClientDefaults.DefaultMaxBatchPayloadBytes))!.GetRawConstantValue()!);

        AssertInvalidOptions(o => o.GrpcKeepAlivePingDelay = TimeSpan.Zero);
        AssertInvalidOptions(o => o.GrpcKeepAlivePingDelay = TimeSpan.FromSeconds(-1));
        AssertInvalidOptions(o => o.GrpcKeepAlivePingTimeout = TimeSpan.Zero);
        AssertInvalidOptions(o => o.GrpcKeepAlivePingTimeout = TimeSpan.FromMilliseconds(-10));
    }

    [TestMethod]
    public async Task GrpcBrokerTransport_ConstructsWithConfiguredKeepAliveAndPreservesDeadlineHeadroom()
    {
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5097"),
            GrpcKeepAlivePingDelay = TimeSpan.FromSeconds(45),
            GrpcKeepAlivePingTimeout = TimeSpan.FromSeconds(15),
            ConfigureGrpcChannel = channelOpts =>
            {
                // Leave HttpHandler null so GrpcBrokerTransport creates the default SocketsHttpHandler.
                Assert.IsNull(channelOpts.HttpHandler);
            },
        };

        await using var transport = new GrpcBrokerTransport(options);

        var fixedTime = new FixedTimeProvider(new DateTimeOffset(2026, 12, 9, 10, 0, 0, TimeSpan.Zero));
        Assert.AreEqual(
            new DateTime(2026, 12, 9, 10, 0, 35, DateTimeKind.Utc),
            GrpcBrokerTransport.ComputeGrpcDeadline(fixedTime, TimeSpan.FromSeconds(30)));
    }

    [TestMethod]
    public async Task FilterPipelineExecutor_ExecutesSendPublishAndConsumeFiltersInFifoOrder()
    {
        var trace = new List<string>();
        var services = new ServiceCollection();
        services.AddSingleton(trace);
        services.AddScoped<FifoSendFilterOne>();
        services.AddScoped<FifoSendFilterTwo>();
        services.AddScoped<FifoPublishFilterOne>();
        services.AddScoped<FifoPublishFilterTwo>();
        services.AddScoped<FifoConsumeFilterOne>();
        services.AddScoped<FifoConsumeFilterTwo>();

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using AsyncServiceScope scope = sp.CreateAsyncScope();

        var sendCtx = new SendContext<Wave2BSingleCommand>(new Wave2BSingleCommand("s"));
        await FilterPipelineExecutor.ExecuteSendFiltersAsync(
            scope.ServiceProvider,
            [typeof(FifoSendFilterOne), typeof(FifoSendFilterTwo)],
            sendCtx,
            (_, _) =>
            {
                trace.Add("send:terminal");
                return Task.CompletedTask;
            },
            TestContext.CancellationToken);

        var pubCtx = new PublishContext<Wave2BSingleEvent>(new Wave2BSingleEvent("p"));
        await FilterPipelineExecutor.ExecutePublishFiltersAsync(
            scope.ServiceProvider,
            [typeof(FifoPublishFilterOne), typeof(FifoPublishFilterTwo)],
            pubCtx,
            (_, _) =>
            {
                trace.Add("pub:terminal");
                return Task.CompletedTask;
            },
            TestContext.CancellationToken);

        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        MessageEnvelope env = serializer.CreateEnvelope(new Wave2BSingleCommand("c"), registry, "src");
        ClientConfigurationSnapshot config = new ServiceBrokerClientConfigurator().BuildSnapshot(registry, new KebabCaseEndpointNameFormatter());
        var pipeline = new OutgoingMessagePipeline(
            sp.GetRequiredService<IServiceScopeFactory>(),
            config,
            registry,
            serializer,
            TimeProvider.System);
        var consumeCtx = new ClientConsumeContext<Wave2BSingleCommand>(
            new Wave2BSingleCommand("c"),
            env,
            new ServiceBrokerReceiveInfo("del-fifo", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            scope.ServiceProvider,
            pipeline,
            new AtomicOutgoingBuffer(config.Options.MaxBatchPayloadBytes),
            expectsResponse: false,
            TestContext.CancellationToken);

        await FilterPipelineExecutor.ExecuteConsumeFiltersAsync(
            scope.ServiceProvider,
            [typeof(FifoConsumeFilterOne), typeof(FifoConsumeFilterTwo)],
            consumeCtx,
            (_, _) =>
            {
                trace.Add("consume:terminal");
                return Task.CompletedTask;
            },
            TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedFilterExecutionOrder, trace);
    }

    [TestMethod]
    public async Task EmptyBatches_EmitZeroPhantomProducerActivitiesZeroTransportCallsAndZeroObjectRegistration()
    {
        const string endpointName = "wave2b-empty-batch-ep";
        var activities = new ConcurrentQueue<Activity>();
        using var listener = CreateProducerActivityListener(
            activities,
            a => a.OperationName.Contains(endpointName, StringComparison.Ordinal)
                || a.OperationName.Contains("wave2b-batch", StringComparison.Ordinal)
                || a.OperationName.Contains("system:object", StringComparison.Ordinal));

        var transport = new RecordingClientTransport();
        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(o => o.ApplicationName = "wave2b-empty-batch"));

        await using ServiceProvider sp = services.BuildServiceProvider();
        IBus bus = sp.GetRequiredService<IBus>();
        ISendEndpoint ep = await bus.GetSendEndpointAsync(endpointName, TestContext.CancellationToken);
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();

        await bus.PublishBatchAsync(Array.Empty<Wave2BBatchEvent>(), cancellationToken: TestContext.CancellationToken);
        await bus.PublishBatchAsync(Array.Empty<object>(), cancellationToken: TestContext.CancellationToken);
        await ep.SendBatchAsync(Array.Empty<Wave2BBatchCommand>(), cancellationToken: TestContext.CancellationToken);
        await ep.SendBatchAsync(Array.Empty<object>(), cancellationToken: TestContext.CancellationToken);

        Assert.IsEmpty(activities, "Empty batches must not emit phantom Producer activities.");
        Assert.IsEmpty(transport.SentBatches);
        Assert.IsEmpty(transport.PublishedBatches);

        string objectUrn = new DefaultMessageTypeNameFormatter().FormatMessageType(typeof(object));
        Assert.IsFalse(
            registry.TryGetClrType(objectUrn, out _),
            "Empty object-typed batches must not register System.Object.");
    }

    [TestMethod]
    public async Task SingleAndBatchOutgoingPaths_InjectTraceParentMatchingProducerActivityId()
    {
        const string singleSendEp = "wave2b-trace-single-ep";
        const string batchSendEp = "wave2b-trace-batch-ep";
        const string requestEp = "wave2b-trace-req-ep";
        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        string singleEventUrn = registry.GetMessageTypeUrn<Wave2BSingleEvent>();
        string batchEventUrn = registry.GetMessageTypeUrn<Wave2BBatchEvent>();
        MessageEnvelope replyEnv = serializer.CreateEnvelope(new Wave2BReply("ok"), registry, "svc");

        var activities = new ConcurrentQueue<Activity>();
        using var listener = CreateProducerActivityListener(
            activities,
            a => a.OperationName.Contains(singleSendEp, StringComparison.Ordinal)
                || a.OperationName.Contains(batchSendEp, StringComparison.Ordinal)
                || a.OperationName.Contains(requestEp, StringComparison.Ordinal)
                || a.OperationName.Contains(singleEventUrn, StringComparison.Ordinal)
                || a.OperationName.Contains(batchEventUrn, StringComparison.Ordinal));

        var transport = new RecordingClientTransport
        {
            NextRequestResponse = new BrokerRequestTransportResponse(false, serializer.SerializeEnvelope(replyEnv)),
        };

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "wave2b-trace-app");
            cfg.AddRequestClient<Wave2BRequest>(requestEp);
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        IBus bus = sp.GetRequiredService<IBus>();
        ISendEndpoint singleEp = await bus.GetSendEndpointAsync(singleSendEp, TestContext.CancellationToken);
        ISendEndpoint batchEp = await bus.GetSendEndpointAsync(batchSendEp, TestContext.CancellationToken);

        // 1. Single Send
        await singleEp.SendAsync(new Wave2BSingleCommand("s1"), TestContext.CancellationToken);
        MessageEnvelope singleSendEnv = serializer.DeserializeEnvelope(transport.SingleSends.Single().EnvelopeJsonUtf8);
        Activity singleSendActivity = activities.Single(a => a.OperationName == $"send {singleSendEp}");
        Assert.AreEqual(singleSendActivity.Id, singleSendEnv.Headers[ServiceBrokerHeaders.TraceParent]);

        // 2. Single Publish
        await bus.PublishAsync(new Wave2BSingleEvent("e1"), TestContext.CancellationToken);
        MessageEnvelope singlePubEnv = serializer.DeserializeEnvelope(transport.SinglePublishes.Single().EnvelopeJsonUtf8);
        Activity singlePubActivity = activities.Single(a => a.OperationName == $"publish {singleEventUrn}");
        Assert.AreEqual(singlePubActivity.Id, singlePubEnv.Headers[ServiceBrokerHeaders.TraceParent]);

        // 3. Single Request
        IRequestClient<Wave2BRequest> requestClient = bus.CreateRequestClient<Wave2BRequest>();
        _ = await requestClient.GetResponseAsync<Wave2BReply>(new Wave2BRequest("r1"), TestContext.CancellationToken);
        MessageEnvelope reqEnv = serializer.DeserializeEnvelope(transport.RequestEnvelopes.Single());
        Activity reqActivity = activities.Single(a => a.OperationName == $"request {requestEp}");
        Assert.AreEqual(reqActivity.Id, reqEnv.Headers[ServiceBrokerHeaders.TraceParent]);

        // 4. SendBatchAsync<object> (deferred registration on first item, traceparent == batchActivity.Id for all items)
        await batchEp.SendBatchAsync<object>(
            [new Wave2BBatchCommand("b1"), new Wave2BBatchCommand("b2")],
            cancellationToken: TestContext.CancellationToken);
        Activity sendBatchActivity = activities.Single(a => a.OperationName == $"send {batchSendEp}");
        Assert.AreEqual(2, sendBatchActivity.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingBatchMessageCount));
        foreach (OutgoingTransportMessage msg in transport.SentBatches.Single())
        {
            MessageEnvelope env = serializer.DeserializeEnvelope(msg.EnvelopeJsonUtf8);
            Assert.AreEqual(sendBatchActivity.Id, env.Headers[ServiceBrokerHeaders.TraceParent]);
        }

        // 5. PublishBatchAsync<object> (deferred registration on first item, traceparent == batchActivity.Id for all items)
        await bus.PublishBatchAsync<object>(
            [new Wave2BBatchEvent("p1"), new Wave2BBatchEvent("p2")],
            cancellationToken: TestContext.CancellationToken);
        Activity pubBatchActivity = activities.Single(a => a.OperationName == $"publish {batchEventUrn}");
        Assert.AreEqual(2, pubBatchActivity.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingBatchMessageCount));
        foreach (OutgoingTransportMessage msg in transport.PublishedBatches.Single())
        {
            MessageEnvelope env = serializer.DeserializeEnvelope(msg.EnvelopeJsonUtf8);
            Assert.AreEqual(pubBatchActivity.Id, env.Headers[ServiceBrokerHeaders.TraceParent]);
        }
    }

    [TestMethod]
    public async Task BufferedConsumeContext_RecordsActivityErrorOnFailureAndEmitsZeroMetricsWhileBuffering()
    {
        const string bufferedEp = "wave2b-buffered-err-ep";
        long sentCount = 0;
        long publishedCount = 0;
        string bufferedEventUrn = new MessageTypeRegistry().GetMessageTypeUrn<Wave2BBufferedEvent>();
        using var meterListener = CreateMetricsListener(
            bufferedEp,
            bufferedEventUrn,
            () => Interlocked.Increment(ref sentCount),
            () => Interlocked.Increment(ref publishedCount));

        var activities = new ConcurrentQueue<Activity>();
        using var activityListener = CreateProducerActivityListener(
            activities,
            a => a.OperationName == $"send {bufferedEp}"
                || a.OperationName == $"publish {bufferedEventUrn}");

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new RecordingClientTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "wave2b-buffered-app";
                o.MaxBatchPayloadBytes = 2_500;
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
        OutgoingMessagePipeline pipeline = sp.GetRequiredService<OutgoingMessagePipeline>();

        MessageEnvelope incomingEnv = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
            new Wave2BSingleCommand("in"),
            registry,
            "src");

        var outgoingBuffer = new AtomicOutgoingBuffer(config.Options.MaxBatchPayloadBytes);

        var consumeContext = new ClientConsumeContext<Wave2BSingleCommand>(
            new Wave2BSingleCommand("in"),
            incomingEnv,
            new ServiceBrokerReceiveInfo("del-w2b", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            sp,
            pipeline,
            outgoingBuffer,
            expectsResponse: true,
            TestContext.CancellationToken);

        ISendEndpoint downstreamEp = await consumeContext.GetSendEndpointAsync(bufferedEp, TestContext.CancellationToken);

        // Oversized publish & oversized send must both set ActivityStatusCode.Error and record exception events.
        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(
            () => consumeContext.PublishAsync(new Wave2BBufferedEvent(new string('A', 2_500)), TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(
            () => downstreamEp.SendAsync(new Wave2BSingleCommand(new string('B', 2_500)), TestContext.CancellationToken));

        // Valid small buffered publish & send must emit zero metrics during buffering and propagate traceparent.
        await consumeContext.PublishAsync(new Wave2BBufferedEvent("ok"), TestContext.CancellationToken);
        await downstreamEp.SendAsync(new Wave2BSingleCommand("ok"), TestContext.CancellationToken);

        Assert.AreEqual(0, Interlocked.Read(ref sentCount), "Buffered send must emit zero metrics before ACK.");
        Assert.AreEqual(0, Interlocked.Read(ref publishedCount), "Buffered publish must emit zero metrics before ACK.");
        Assert.HasCount(1, outgoingBuffer.SnapshotPublishes());
        Assert.HasCount(1, outgoingBuffer.SnapshotSends());

        Activity[] captured = [.. activities];
        Assert.HasCount(4, captured);
        Activity[] failed = captured.Where(static a => a.Status == ActivityStatusCode.Error).ToArray();
        Assert.HasCount(2, failed, "Both failing buffered publish and buffered send must record Error status.");
        Assert.IsTrue(failed.All(static a => a.Events.Any(static e => e.Name == "exception")));

        // RespondAsync must NOT start a Producer Activity and must still populate ResponseEnvelopeBytes.
        activities.Clear();
        await consumeContext.RespondAsync(new Wave2BReply("reply-ok"), TestContext.CancellationToken);
        Assert.IsEmpty(activities, "RespondAsync must run with startProduceActivity: false.");
        Assert.IsTrue(outgoingBuffer.ResponseEnvelopeBytes.HasValue);

        // Double-reply remains rejected.
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => consumeContext.RespondAsync(new Wave2BReply("reply-2"), TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task DirectTransportFailure_EmitsZeroMetricsAndRequestShortCircuitThrowsInvalidOperation()
    {
        const string failSendEp = "wave2b-fail-send-ep";
        const string failReqEp = "wave2b-fail-req-ep";
        long sentCount = 0;
        long publishedCount = 0;
        string failEventUrn = new MessageTypeRegistry().GetMessageTypeUrn<Wave2BFailEvent>();
        using var meterListener = CreateMetricsListener(
            failSendEp,
            failEventUrn,
            () => Interlocked.Increment(ref sentCount),
            () => Interlocked.Increment(ref publishedCount));

        var transport = new RecordingClientTransport { ThrowOnSendAndPublish = true };
        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "wave2b-fail-app");
            cfg.AddRequestClient<Wave2BRequest>(failReqEp);
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        IBus bus = sp.GetRequiredService<IBus>();
        ISendEndpoint ep = await bus.GetSendEndpointAsync(failSendEp, TestContext.CancellationToken);

        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(
            () => ep.SendAsync(new Wave2BSingleCommand("x"), TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(
            () => bus.PublishAsync(new Wave2BFailEvent("y"), TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(
            () => bus.CreateRequestClient<Wave2BRequest>().GetResponseAsync<Wave2BReply>(new Wave2BRequest("z"), TestContext.CancellationToken));

        Assert.AreEqual(0, Interlocked.Read(ref sentCount), "Failed direct send/request must not record sent metrics.");
        Assert.AreEqual(0, Interlocked.Read(ref publishedCount), "Failed direct publish must not record published metrics.");

        // Short-circuiting send filter on RequestClient must preserve InvalidOperationException.
        var shortCircuitServices = new ServiceCollection();
        shortCircuitServices.AddSingleton<IBrokerGrpcTransport>(new RecordingClientTransport());
        shortCircuitServices.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "wave2b-shortcircuit-app");
            cfg.AddSendFilter<ShortCircuitSendFilter>();
            cfg.AddRequestClient<Wave2BRequest>(failReqEp);
        });

        await using ServiceProvider shortSp = shortCircuitServices.BuildServiceProvider();
        IRequestClient<Wave2BRequest> shortClient = shortSp.GetRequiredService<IBus>().CreateRequestClient<Wave2BRequest>();
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => shortClient.GetResponseAsync<Wave2BReply>(new Wave2BRequest("sc"), TestContext.CancellationToken));
    }

    [TestMethod]
    public void PolymorphicPayloadDeserializer_HandlesConcreteInterfaceAndAbstractTargets()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        var concrete = new PolyWave2BConcreteEvent("evt-1", 42);
        MessageEnvelope envelope = serializer.CreateEnvelope(concrete, registry, "src");

        IPolyWave2BEvent viaInterface = PolymorphicPayloadDeserializer.Deserialize<IPolyWave2BEvent>(envelope, registry, serializer);
        Assert.IsInstanceOfType<PolyWave2BConcreteEvent>(viaInterface);
        Assert.AreEqual("evt-1", viaInterface.Id);
        Assert.AreEqual(42, ((PolyWave2BConcreteEvent)viaInterface).Count);

        PolyWave2BAbstractBase viaAbstract = PolymorphicPayloadDeserializer.Deserialize<PolyWave2BAbstractBase>(envelope, registry, serializer);
        Assert.IsInstanceOfType<PolyWave2BConcreteEvent>(viaAbstract);
        Assert.AreEqual("evt-1", viaAbstract.Id);

        PolyWave2BConcreteEvent viaConcrete = PolymorphicPayloadDeserializer.Deserialize<PolyWave2BConcreteEvent>(envelope, registry, serializer);
        Assert.AreEqual("evt-1", viaConcrete.Id);
        Assert.AreEqual(42, viaConcrete.Count);

        // Unregistered concrete envelope targeting an interface falls back to typeof(T) and fails interface deserialization;
        // invalid JSON payload propagates MessageSerializationException.
        var freshRegistry = new MessageTypeRegistry();
        Assert.ThrowsExactly<NotSupportedException>(
            () => PolymorphicPayloadDeserializer.Deserialize<IPolyWave2BEvent>(envelope, freshRegistry, serializer));

        using JsonDocument invalidDoc = JsonDocument.Parse("123");
        MessageEnvelope invalidPayloadEnv = envelope with { Payload = invalidDoc.RootElement.Clone() };
        Assert.ThrowsExactly<MessageSerializationException>(
            () => PolymorphicPayloadDeserializer.Deserialize<IPolyWave2BEvent>(invalidPayloadEnv, registry, serializer));
    }

    private static void AssertInvalidOptions(Action<ServiceBrokerClientOptions> mutate)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
        {
            var services = new ServiceCollection();
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o =>
                {
                    o.ApplicationName = "wave2b-bounds";
                    mutate(o);
                });
            });
        });
    }

    private static ActivityListener CreateProducerActivityListener(
        ConcurrentQueue<Activity> sink,
        Func<Activity, bool> filter)
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = static s => s.Name == ServiceBrokerDiagnostics.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a =>
            {
                if (a.Kind == ActivityKind.Producer && filter(a))
                {
                    sink.Enqueue(a);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private static MeterListener CreateMetricsListener(
        string targetEndpoint,
        string targetMessageTypeFragment,
        Action onSent,
        Action onPublished)
    {
        var meterListener = new MeterListener
        {
            InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, _, tags, _) =>
        {
            if (instrument.Name == "servicebroker.messages.sent")
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName
                        && Equals(tag.Value, targetEndpoint))
                    {
                        onSent();
                    }
                }
            }
            else if (instrument.Name == "servicebroker.messages.published")
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType
                        && tag.Value?.ToString()?.Contains(targetMessageTypeFragment, StringComparison.Ordinal) == true)
                    {
                        onPublished();
                    }
                }
            }
        });
        meterListener.Start();
        return meterListener;
    }

    private sealed class ShortCircuitSendFilter : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class FifoSendFilterOne(List<string> trace) : ISendFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            trace.Add("send:1:enter");
            await next(context, cancellationToken).ConfigureAwait(false);
            trace.Add("send:1:exit");
        }
    }

    private sealed class FifoSendFilterTwo(List<string> trace) : ISendFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            trace.Add("send:2:enter");
            await next(context, cancellationToken).ConfigureAwait(false);
            trace.Add("send:2:exit");
        }
    }

    private sealed class FifoPublishFilterOne(List<string> trace) : IPublishFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            trace.Add("pub:1:enter");
            await next(context, cancellationToken).ConfigureAwait(false);
            trace.Add("pub:1:exit");
        }
    }

    private sealed class FifoPublishFilterTwo(List<string> trace) : IPublishFilter
    {
        public async Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            trace.Add("pub:2:enter");
            await next(context, cancellationToken).ConfigureAwait(false);
            trace.Add("pub:2:exit");
        }
    }

    private sealed class FifoConsumeFilterOne(List<string> trace) : IConsumeFilter
    {
        public async Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            trace.Add("consume:1:enter");
            await next(context, cancellationToken).ConfigureAwait(false);
            trace.Add("consume:1:exit");
        }
    }

    private sealed class FifoConsumeFilterTwo(List<string> trace) : IConsumeFilter
    {
        public async Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken)
        {
            trace.Add("consume:2:enter");
            await next(context, cancellationToken).ConfigureAwait(false);
            trace.Add("consume:2:exit");
        }
    }

    private sealed class RecordingClientTransport : IBrokerGrpcTransport
    {
        public bool ThrowOnSendAndPublish { get; set; }
        public BrokerRequestTransportResponse? NextRequestResponse { get; set; }
        public ConcurrentQueue<OutgoingTransportMessage> SingleSends { get; } = new();
        public ConcurrentQueue<OutgoingTransportMessage> SinglePublishes { get; } = new();
        public ConcurrentQueue<IReadOnlyList<OutgoingTransportMessage>> SentBatches { get; } = new();
        public ConcurrentQueue<IReadOnlyList<OutgoingTransportMessage>> PublishedBatches { get; } = new();
        public ConcurrentQueue<ReadOnlyMemory<byte>> RequestEnvelopes { get; } = new();

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            if (ThrowOnSendAndPublish)
            {
                throw new BrokerUnavailableException("Simulated send failure.");
            }

            SingleSends.Enqueue(message);
            return Task.CompletedTask;
        }

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            if (ThrowOnSendAndPublish)
            {
                throw new BrokerUnavailableException("Simulated batch send failure.");
            }

            SentBatches.Enqueue(messages);
            return Task.CompletedTask;
        }

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            if (ThrowOnSendAndPublish)
            {
                throw new BrokerUnavailableException("Simulated publish failure.");
            }

            SinglePublishes.Enqueue(message);
            return Task.FromResult(1);
        }

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            if (ThrowOnSendAndPublish)
            {
                throw new BrokerUnavailableException("Simulated batch publish failure.");
            }

            PublishedBatches.Enqueue(messages);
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
            if (ThrowOnSendAndPublish)
            {
                throw new BrokerUnavailableException("Simulated request failure.");
            }

            RequestEnvelopes.Enqueue(requestEnvelopeJsonUtf8);
            return Task.FromResult(NextRequestResponse ?? throw new InvalidOperationException("No NextRequestResponse configured."));
        }

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed record Wave2BSingleCommand(string Text);
    private sealed record Wave2BSingleEvent(string Text);
    private sealed record Wave2BBatchCommand(string Text);
    private sealed record Wave2BBatchEvent(string Text);
    private sealed record Wave2BBufferedEvent(string Text);
    private sealed record Wave2BFailEvent(string Text);
    private sealed record Wave2BRequest(string Text);
    private sealed record Wave2BReply(string Text);

    [MessageType("urn:message:tests:wave2b-poly-iface:v1")]
    private interface IPolyWave2BEvent
    {
        string Id { get; }
    }

    [MessageType("urn:message:tests:wave2b-poly-base:v1")]
    private abstract record PolyWave2BAbstractBase(string Id) : IPolyWave2BEvent;

    private sealed record PolyWave2BConcreteEvent(string Id, int Count) : PolyWave2BAbstractBase(Id);
}
