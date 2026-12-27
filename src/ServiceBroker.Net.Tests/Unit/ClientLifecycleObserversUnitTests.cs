using System.Diagnostics.Metrics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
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

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 2 Feature #09 client lifecycle observers: <see cref="BrokerObserverRegistry"/>,
/// <see cref="BrokerObserverHub"/>, <c>IBus.Connect*Observer</c>, DI <c>Add*Observer&lt;T&gt;()</c>,
/// circular-DI prevention, exception isolation with secret scrubbing, batch semantics,
/// retry/deserialization/shutdown behavior, and <see cref="SendContext.DestinationEndpoint"/> population.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientLifecycleObserversUnitTests
{
    private static readonly string[] ExpectedStartStopEvents = ["bus:pre-start", "bus:post-start", "bus:pre-stop", "bus:post-stop"];
    private static readonly string[] ExpectedStartFaultEvents = ["bus:pre-start", "bus:start-faulted:ServiceBrokerConfigurationException"];
    private static readonly string[] ExpectedStopFaultEvents = ["bus:pre-stop", "bus:stop-faulted:InvalidOperationException"];
    private static readonly string[] ExpectedFifoPublishEvents =
    [
        "pre:raw-di",
        "pre:di",
        "pre:dyn-1",
        "pre:dyn-2",
        "post:raw-di",
        "post:di",
        "post:dyn-1",
        "post:dyn-2",
    ];
    private static readonly string[] ExpectedAfterDisposeEvents = ["pre:raw-di", "pre:di", "pre:dyn-2", "post:raw-di", "post:di", "post:dyn-2"];
    private static readonly string[] ExpectedHealthyEvents = ["pre:healthy", "post:healthy"];
    private static readonly string[] ExpectedSinglePublishEvents = ["pre:pub", "post:pub", "pre:pub", "post:pub"];
    private static readonly string[] ExpectedBatchPublishSuccessEvents = ["pre:pub", "pre:pub", "post:pub", "post:pub"];
    private static readonly string[] ExpectedBatchPublishFaultEvents = ["pre:pub", "pre:pub", "fault:pub", "fault:pub"];
    private static readonly string[] ExpectedRetryEvents =
    [
        "rx:pre",
        "cx:pre",
        "cx:fault:InvalidOperationException",
        "cx:pre",
        "cx:post",
        "rx:post",
    ];
    private static readonly string[] ExpectedShutdownCancelEvents = ["rx:pre", "cx:pre"];
    private static readonly (string Stage, string? Destination)[] ExpectedSendAllOps =
    [
        ("pre", "orders-dest"),
        ("post", "orders-dest"),
        ("pre", "orders-sched"),
        ("post", "orders-sched"),
        ("pre", "responder-dest"),
        ("post", "responder-dest"),
        ("pre", null),
        ("post", null),
    ];
    private static readonly (string Stage, string? Destination)[] ExpectedBatchSendSuccess =
    [
        ("pre", "batch-dest"),
        ("pre", "batch-dest"),
        ("post", "batch-dest"),
        ("post", "batch-dest"),
    ];
    private static readonly (string Stage, string? Destination)[] ExpectedBatchSendFault =
    [
        ("pre", "batch-dest"),
        ("pre", "batch-dest"),
        ("fault", "batch-dest"),
        ("fault", "batch-dest"),
    ];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task BusObserver_ZeroEndpointSendOnlyClient_InvokesPreAndPostStartAndStopInOrder()
    {
        var events = new List<string>();
        var services = CreateBaseServices(new StubTransport());
        services.AddSingleton(events);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "send-only-observers");
            cfg.AddBusObserver<RecordingBusObserver>();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        ServiceBrokerClientHostedService hosted = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        await hosted.StopAsync(TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedStartStopEvents, events);
    }

    [TestMethod]
    public async Task BusObserver_StartupFailure_InvokesStartFaultedAndRethrowsOriginalException()
    {
        var expected = new ServiceBrokerConfigurationException("invalid endpoint config");
        var events = new List<string>();
        var transport = new StubTransport { OnRegisterEndpoint = _ => Task.FromException(expected) };
        var services = CreateBaseServices(transport);
        services.AddSingleton(events);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "start-fault-observers");
            cfg.AddBusObserver<RecordingBusObserver>();
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<PassThroughOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        ServiceBrokerClientHostedService hosted = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        ServiceBrokerConfigurationException actual = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => hosted.StartAsync(TestContext.CancellationToken));

        Assert.AreSame(expected, actual);
        CollectionAssert.AreEqual(ExpectedStartFaultEvents, events);
    }

    [TestMethod]
    public async Task BusObserver_StopFailure_InvokesStopFaultedAndRethrowsOriginalException()
    {
        var expected = new InvalidOperationException("stop boom");
        var events = new List<string>();
        var transport = new StubTransport
        {
            OpenStreamOverride = _ => new FaultingStopStream(expected),
        };
        var services = CreateBaseServices(transport);
        services.AddSingleton(events);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "stop-fault-observers");
            cfg.AddBusObserver<RecordingBusObserver>();
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<PassThroughOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        ServiceBrokerClientHostedService hosted = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        events.Clear();

        InvalidOperationException actual = await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => hosted.StopAsync(TestContext.CancellationToken));

        Assert.AreSame(expected, actual);
        CollectionAssert.AreEqual(ExpectedStopFaultEvents, events);
    }

    [TestMethod]
    public async Task Observers_FifoOrdering_CombinesDeduplicatedDiRawSingletonAndDynamicSubscriptions()
    {
        var events = new List<string>();
        var services = CreateBaseServices(new StubTransport());
        services.AddSingleton(events);
        services.AddSingleton<IPublishObserver>(new NamedPublishObserver("raw-di", events));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "fifo-observers");
            // Registering the same type twice must be deduplicated via TryAddEnumerable.
            cfg.AddPublishObserver<DiPublishObserver>();
            cfg.AddPublishObserver<DiPublishObserver>();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();

        IDisposable sub1 = bus.ConnectPublishObserver(new NamedPublishObserver("dyn-1", events));
        IDisposable sub2 = bus.ConnectPublishObserver(new NamedPublishObserver("dyn-2", events));

        await bus.PublishAsync(new ObserverOrder("o-1"), TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedFifoPublishEvents, events);

        // Disposing sub1 multiple times is idempotent and stops only sub1 callbacks.
        events.Clear();
        Parallel.For(0, 8, _ => sub1.Dispose());

        await bus.PublishAsync(new ObserverOrder("o-2"), TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedAfterDisposeEvents, events);

        sub2.Dispose();
    }

    [TestMethod]
    public async Task DynamicObserver_ConnectNullThrows_AndConnectingSameInstanceTwiceRemovesOnlyDisposedHandle()
    {
        var services = CreateBaseServices(new StubTransport());
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(opt => opt.ApplicationName = "dup-connect"));

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();

        Assert.ThrowsExactly<ArgumentNullException>(() => bus.ConnectBusObserver(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => bus.ConnectReceiveObserver(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => bus.ConnectConsumeObserver(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => bus.ConnectSendObserver(null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => bus.ConnectPublishObserver(null!));

        var events = new List<string>();
        var observer = new NamedPublishObserver("shared", events);
        IDisposable first = bus.ConnectPublishObserver(observer);
        IDisposable second = bus.ConnectPublishObserver(observer);

        await bus.PublishAsync(new ObserverOrder("a"), TestContext.CancellationToken);
        Assert.AreEqual(2, events.Count(static e => e == "pre:shared"));

        events.Clear();
        first.Dispose();
        await bus.PublishAsync(new ObserverOrder("b"), TestContext.CancellationToken);
        Assert.AreEqual(1, events.Count(static e => e == "pre:shared"));

        events.Clear();
        second.Dispose();
        await bus.PublishAsync(new ObserverOrder("c"), TestContext.CancellationToken);
        Assert.IsEmpty(events);
    }

    [TestMethod]
    public async Task Observer_InjectingIBusInConstructor_ResolvesWithoutCircularDependency()
    {
        var services = CreateBaseServices(new StubTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "no-circular-di");
            cfg.AddBusObserver<BusInjectingObserver>();
            cfg.AddReceiveObserver<BusInjectingObserver>();
            cfg.AddConsumeObserver<BusInjectingObserver>();
            cfg.AddSendObserver<BusInjectingObserver>();
            cfg.AddPublishObserver<BusInjectingObserver>();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();
        ServiceBrokerClientHostedService hosted = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        await bus.PublishAsync(new ObserverOrder("ok"), TestContext.CancellationToken);
        ISendEndpoint endpoint = await bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        await endpoint.SendAsync(new ObserverOrder("ok"), TestContext.CancellationToken);
        await hosted.StopAsync(TestContext.CancellationToken);

        BusInjectingObserver observer = provider.GetServices<IBusObserver>().OfType<BusInjectingObserver>().Single();
        Assert.AreSame(bus, observer.InjectedBus);
    }

    [TestMethod]
    public async Task ThrowingObserver_IsolatesRegularAndTaskCanceledExceptions_ScrubsSecrets_Logs6004_AndRecordsMetric()
    {
        var loggerProvider = new CapturingLoggerProvider();
        var events = new List<string>();
        long observerErrorCount = 0;
        var observedKinds = new List<string>();

        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.observers.errors")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            Interlocked.Add(ref observerErrorCount, measurement);
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerObserverKind && tag.Value is string kind)
                {
                    lock (observedKinds)
                    {
                        observedKinds.Add(kind);
                    }
                }
            }
        });
        meterListener.Start();

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddSingleton<IBrokerGrpcTransport>(new StubTransport());
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(opt => opt.ApplicationName = "isolation-test"));

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();

        using IDisposable throwingRegular = bus.ConnectPublishObserver(
            new ThrowingPublishObserver(new InvalidOperationException("connection failed; Password=SuperSecretPassword123;")));
        using IDisposable throwingCanceled = bus.ConnectPublishObserver(
            new ThrowingPublishObserver(new TaskCanceledException("internal observer timeout")));
        using IDisposable healthy = bus.ConnectPublishObserver(new NamedPublishObserver("healthy", events));

        await bus.PublishAsync(new ObserverOrder("still-works"), TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedHealthyEvents, events);
        // 2 throwing observers * 2 callbacks (PrePublish + PostPublish) = 4 isolated errors.
        Assert.AreEqual(4, Interlocked.Read(ref observerErrorCount));
        Assert.IsTrue(observedKinds.All(static k => k == ServiceBrokerDiagnostics.ObserverKinds.Publish));

        List<CapturedLogEntry> entries = loggerProvider.Snapshot();
        Assert.IsGreaterThanOrEqualTo(4, entries.Count(static e => e.EventId.Id == ClientLogEventIds.ObserverCallbackFaulted && e.Level == LogLevel.Warning));
        Assert.IsFalse(
            entries.Any(static e => e.Message.Contains("SuperSecretPassword123", StringComparison.Ordinal)),
            "Observer fault logs must scrub secrets before logging EventId 6004.");
    }

    [TestMethod]
    public async Task SendAndPublishObservers_CoverSingleScheduledRequestRespond_AndPopulateDestinationEndpoint()
    {
        var sendLog = new List<(string Stage, string? Destination)>();
        var publishLog = new List<string>();
        var transport = new StubTransport
        {
            OnRequest = (serializer, registry, requestBytes) =>
            {
                MessageEnvelope reqEnv = serializer.DeserializeEnvelope(requestBytes);
                var respCtx = new SendContext { CorrelationId = reqEnv.CorrelationId ?? reqEnv.MessageId };
                MessageEnvelope respEnv = serializer.CreateEnvelope(
                    new ObserverReply("pong"),
                    registry,
                    "svc://responder",
                    context: respCtx);
                respEnv = respEnv with
                {
                    Headers = new Dictionary<string, string>(respEnv.Headers, StringComparer.OrdinalIgnoreCase)
                    {
                        [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Response,
                    },
                };
                return Task.FromResult(new BrokerRequestTransportResponse(IsFault: false, serializer.SerializeEnvelope(respEnv)));
            },
        };

        var services = CreateBaseServices(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "send-pub-all-ops");
            cfg.ReceiveEndpoint("responder", ep => ep.ConfigureConsumer<RespondingOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();
        using IDisposable sendSub = bus.ConnectSendObserver(new RecordingSendObserver(sendLog));
        using IDisposable pubSub = bus.ConnectPublishObserver(new NamedPublishObserver("pub", publishLog));

        // 1. Single Send
        ISendEndpoint endpoint = await bus.GetSendEndpointAsync("orders-dest", TestContext.CancellationToken);
        await endpoint.SendAsync(new ObserverOrder("s1"), TestContext.CancellationToken);

        // 2. Scheduled Send
        await bus.ScheduleSendAsync("orders-sched", TimeSpan.FromMinutes(5), new ObserverOrder("ss1"), cancellationToken: TestContext.CancellationToken);

        // 3. Request
        IRequestClient<ObserverOrder> reqClient = bus.CreateRequestClient<ObserverOrder>("responder-dest");
        Response<ObserverReply> reply = await reqClient.GetResponseAsync<ObserverReply>(new ObserverOrder("r1"), TestContext.CancellationToken);
        Assert.AreEqual("pong", reply.Message.Value);

        // 4. Publish + Scheduled Publish
        await bus.PublishAsync(new ObserverOrder("p1"), TestContext.CancellationToken);
        await bus.SchedulePublishAsync(TimeSpan.FromMinutes(5), new ObserverOrder("sp1"), cancellationToken: TestContext.CancellationToken);

        // 5. Respond inside MessageDispatcher
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        MessageEnvelope incoming = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
            new ObserverOrder("req-in"),
            registry,
            "caller",
            destinationService: "svc://responder");
        var delivery = new ReceivedClientDelivery(
            "d-resp",
            serializer.SerializeEnvelope(incoming),
            CreateReceiveInfo("d-resp"),
            ExpectsResponse: true);

        DeliverySettlementRequest ack = await dispatcher.DispatchAsync(config.Endpoints[0], delivery, TestContext.CancellationToken);
        Assert.IsTrue(ack.IsAck);
        Assert.IsTrue(ack.ResponseEnvelopeBytes.HasValue);

        CollectionAssert.AreEqual(ExpectedSendAllOps, sendLog);

        CollectionAssert.AreEqual(ExpectedSinglePublishEvents, publishLog);
    }

    [TestMethod]
    public async Task BatchSendAndPublishObservers_FirePerItemOnSuccess_PerPreparedItemOnFailure_AndZeroOnEmpty()
    {
        var sendLog = new List<(string Stage, string? Destination)>();
        var publishLog = new List<string>();
        var transport = new StubTransport();
        var services = CreateBaseServices(transport);
        services.AddServiceBrokerClient(cfg => cfg.UseBrokerService(opt => opt.ApplicationName = "batch-observers"));

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();
        using IDisposable sendSub = bus.ConnectSendObserver(new RecordingSendObserver(sendLog));
        using IDisposable pubSub = bus.ConnectPublishObserver(new NamedPublishObserver("pub", publishLog));

        ISendEndpoint endpoint = await bus.GetSendEndpointAsync("batch-dest", TestContext.CancellationToken);

        // Empty batches produce zero callbacks.
        await endpoint.SendBatchAsync<ObserverOrder>([], cancellationToken: TestContext.CancellationToken);
        await bus.PublishBatchAsync<ObserverOrder>([], cancellationToken: TestContext.CancellationToken);
        Assert.IsEmpty(sendLog);
        Assert.IsEmpty(publishLog);

        // Successful batches invoke Pre per item then Post per item.
        await endpoint.SendBatchAsync([new ObserverOrder("s1"), new ObserverOrder("s2")], cancellationToken: TestContext.CancellationToken);
        await bus.PublishBatchAsync([new ObserverOrder("p1"), new ObserverOrder("p2")], cancellationToken: TestContext.CancellationToken);

        CollectionAssert.AreEqual(ExpectedBatchSendSuccess, sendLog);
        CollectionAssert.AreEqual(ExpectedBatchPublishSuccessEvents, publishLog);

        // Transport failure invokes Fault for every prepared item and rethrows.
        sendLog.Clear();
        publishLog.Clear();
        transport.OnSendBatch = _ => Task.FromException(new IOException("send batch down"));
        transport.OnPublishBatch = _ => Task.FromException(new IOException("publish batch down"));

        await Assert.ThrowsExactlyAsync<IOException>(
            () => endpoint.SendBatchAsync([new ObserverOrder("s3"), new ObserverOrder("s4")], cancellationToken: TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<IOException>(
            () => bus.PublishBatchAsync([new ObserverOrder("p3"), new ObserverOrder("p4")], cancellationToken: TestContext.CancellationToken));

        CollectionAssert.AreEqual(ExpectedBatchSendFault, sendLog);
        CollectionAssert.AreEqual(ExpectedBatchPublishFaultEvents, publishLog);
    }

    [TestMethod]
    public async Task ReceiveAndConsumeObservers_ReceiveFiresOnceWithElapsed_ConsumeFiresPerTier1RetryAttempt()
    {
        var events = new List<string>();
        var receiveElapsedValues = new List<TimeSpan>();
        var attemptState = new FlakyAttemptState(failuresBeforeSuccess: 1);
        var timeProvider = new SteppingTimeProvider(TimeSpan.FromMilliseconds(25));

        var services = CreateBaseServices(new StubTransport());
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton(attemptState);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "retry-observers");
            cfg.UseImmediateRetry(r => r.Interval(2, TimeSpan.Zero));
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<FlakyOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();
        using IDisposable rxSub = bus.ConnectReceiveObserver(new RecordingReceiveObserver(events, receiveElapsedValues, _ => { }));
        using IDisposable cxSub = bus.ConnectConsumeObserver(new RecordingConsumeObserver(events));

        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();

        MessageEnvelope env = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new ObserverOrder("retry-1"), registry, "caller");
        var delivery = new ReceivedClientDelivery("d-retry", serializer.SerializeEnvelope(env), CreateReceiveInfo("d-retry"), ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(config.Endpoints[0], delivery, TestContext.CancellationToken);

        Assert.IsTrue(settlement.IsAck);
        CollectionAssert.AreEqual(ExpectedRetryEvents, events);
        Assert.HasCount(1, receiveElapsedValues);
        Assert.IsGreaterThan(TimeSpan.Zero, receiveElapsedValues[0]);
    }

    [TestMethod]
    public async Task ReceiveObserver_EnvelopeDeserializationFailure_InvokesReceiveFaultWithNullEnvelope()
    {
        var events = new List<string>();
        var elapsed = new List<TimeSpan>();
        var faultEnvelopes = new List<MessageEnvelope?>();

        var services = CreateBaseServices(new StubTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "bad-envelope-observer");
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<PassThroughOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();
        using IDisposable rxSub = bus.ConnectReceiveObserver(new RecordingReceiveObserver(events, elapsed, faultEnvelopes.Add));

        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        var badDelivery = new ReceivedClientDelivery(
            "d-bad",
            Encoding.UTF8.GetBytes("{not-valid-json"),
            CreateReceiveInfo("d-bad"),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(config.Endpoints[0], badDelivery, TestContext.CancellationToken);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, settlement.NackAction);
        Assert.HasCount(2, events);
        Assert.AreEqual("rx:pre", events[0]);
        Assert.StartsWith("rx:fault:", events[1], StringComparison.Ordinal);
        Assert.HasCount(1, faultEnvelopes);
        Assert.IsNull(faultEnvelopes[0]);
    }

    [TestMethod]
    public async Task ReceiveAndConsumeObservers_HostShutdownCancellation_DoesNotEmitFaultCallbacks()
    {
        var events = new List<string>();
        var services = CreateBaseServices(new StubTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "shutdown-cancel-observers");
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<CancelingOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(ValidateOptions());
        IBus bus = provider.GetRequiredService<IBus>();
        using IDisposable rxSub = bus.ConnectReceiveObserver(new RecordingReceiveObserver(events, [], _ => { }));
        using IDisposable cxSub = bus.ConnectConsumeObserver(new RecordingConsumeObserver(events));

        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();

        MessageEnvelope env = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new ObserverOrder("cancel-me"), registry, "caller");
        var delivery = new ReceivedClientDelivery("d-cancel", serializer.SerializeEnvelope(env), CreateReceiveInfo("d-cancel"), ExpectsResponse: false);

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => dispatcher.DispatchAsync(config.Endpoints[0], delivery, cts.Token));

        CollectionAssert.AreEqual(ExpectedShutdownCancelEvents, events);
    }

    private static ServiceCollection CreateBaseServices(IBrokerGrpcTransport transport)
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        return services;
    }

    private static ServiceProviderOptions ValidateOptions() =>
        new() { ValidateScopes = true, ValidateOnBuild = true };

    private static ServiceBrokerReceiveInfo CreateReceiveInfo(string deliveryId) =>
        new(deliveryId, Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30));

    private sealed record ObserverOrder(string OrderId);

    private sealed record ObserverReply(string Value);

    private sealed class PassThroughOrderConsumer : IConsumer<ObserverOrder>
    {
        public Task ConsumeAsync(ConsumeContext<ObserverOrder> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class RespondingOrderConsumer : IConsumer<ObserverOrder>
    {
        public Task ConsumeAsync(ConsumeContext<ObserverOrder> context, CancellationToken cancellationToken) =>
            context.RespondAsync(new ObserverReply("pong"), cancellationToken);
    }

    private sealed class CancelingOrderConsumer : IConsumer<ObserverOrder>
    {
        public Task ConsumeAsync(ConsumeContext<ObserverOrder> context, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }
    }

    private sealed class FlakyAttemptState(int failuresBeforeSuccess)
    {
        public int FailuresRemaining { get; set; } = failuresBeforeSuccess;
    }

    private sealed class FlakyOrderConsumer(FlakyAttemptState state) : IConsumer<ObserverOrder>
    {
        public Task ConsumeAsync(ConsumeContext<ObserverOrder> context, CancellationToken cancellationToken)
        {
            if (state.FailuresRemaining > 0)
            {
                state.FailuresRemaining--;
                throw new InvalidOperationException("transient boom");
            }

            return Task.CompletedTask;
        }
    }

    private sealed class RecordingBusObserver(List<string> events) : IBusObserver
    {
        public Task PreStartAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            events.Add("bus:pre-start");
            return Task.CompletedTask;
        }

        public Task PostStartAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            events.Add("bus:post-start");
            return Task.CompletedTask;
        }

        public Task StartFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken = default)
        {
            events.Add($"bus:start-faulted:{exception.GetType().Name}");
            return Task.CompletedTask;
        }

        public Task PreStopAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            events.Add("bus:pre-stop");
            return Task.CompletedTask;
        }

        public Task PostStopAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            events.Add("bus:post-stop");
            return Task.CompletedTask;
        }

        public Task StopFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken = default)
        {
            events.Add($"bus:stop-faulted:{exception.GetType().Name}");
            return Task.CompletedTask;
        }
    }

    private sealed class DiPublishObserver(List<string> events) : IPublishObserver
    {
        public Task PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add("pre:di");
            return Task.CompletedTask;
        }

        public Task PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add("post:di");
            return Task.CompletedTask;
        }
    }

    private sealed class NamedPublishObserver(string name, List<string> events) : IPublishObserver
    {
        public Task PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add($"pre:{name}");
            return Task.CompletedTask;
        }

        public Task PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add($"post:{name}");
            return Task.CompletedTask;
        }

        public Task PublishFaultAsync<TMessage>(PublishContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add($"fault:{name}");
            return Task.CompletedTask;
        }
    }

    private sealed class ThrowingPublishObserver(Exception exception) : IPublishObserver
    {
        public Task PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class => Task.FromException(exception);

        public Task PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class => throw exception;
    }

    private sealed class RecordingSendObserver(List<(string Stage, string? Destination)> log) : ISendObserver
    {
        public Task PreSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            log.Add(("pre", context.DestinationEndpoint));
            return Task.CompletedTask;
        }

        public Task PostSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            log.Add(("post", context.DestinationEndpoint));
            return Task.CompletedTask;
        }

        public Task SendFaultAsync<TMessage>(SendContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            log.Add(("fault", context.DestinationEndpoint));
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingReceiveObserver(
        List<string> events,
        List<TimeSpan> elapsedValues,
        Action<MessageEnvelope?> onFaultEnvelope) : IReceiveObserver
    {
        public Task PreReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default)
        {
            events.Add("rx:pre");
            return Task.CompletedTask;
        }

        public Task PostReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default)
        {
            events.Add("rx:post");
            elapsedValues.Add(context.Elapsed);
            return Task.CompletedTask;
        }

        public Task ReceiveFaultAsync(ReceiveContext context, Exception exception, CancellationToken cancellationToken = default)
        {
            events.Add($"rx:fault:{exception.GetType().Name}");
            elapsedValues.Add(context.Elapsed);
            onFaultEnvelope(context.Envelope);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingConsumeObserver(List<string> events) : IConsumeObserver
    {
        public Task PreConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add("cx:pre");
            return Task.CompletedTask;
        }

        public Task PostConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add("cx:post");
            return Task.CompletedTask;
        }

        public Task ConsumeFaultAsync<TMessage>(ConsumeContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            events.Add($"cx:fault:{exception.GetType().Name}");
            return Task.CompletedTask;
        }
    }

    private sealed class BusInjectingObserver(IBus bus) : IBusObserver, IReceiveObserver, IConsumeObserver, ISendObserver, IPublishObserver
    {
        public IBus InjectedBus { get; } = bus;
    }

    private sealed class SteppingTimeProvider(TimeSpan step) : TimeProvider
    {
        private long _ticks;

        public override long GetTimestamp()
        {
            long current = Interlocked.Add(ref _ticks, step.Ticks);
            return current;
        }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
    }

    private sealed class StubTransport : IBrokerGrpcTransport
    {
        private readonly SystemTextJsonMessageSerializer _serializer = new();
        private readonly MessageTypeRegistry _registry = new(new DefaultMessageTypeNameFormatter());

        public Func<ClientEndpointRegistration, Task>? OnRegisterEndpoint { get; init; }

        public Func<IReadOnlyList<OutgoingTransportMessage>, Task>? OnSendBatch { get; set; }

        public Func<IReadOnlyList<OutgoingTransportMessage>, Task>? OnPublishBatch { get; set; }

        public Func<SystemTextJsonMessageSerializer, MessageTypeRegistry, ReadOnlyMemory<byte>, Task<BrokerRequestTransportResponse>>? OnRequest { get; init; }

        public Func<ClientEndpointRegistration, IBrokerConsumeStream>? OpenStreamOverride { get; init; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            OnRegisterEndpoint?.Invoke(endpoint) ?? Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            OnSendBatch?.Invoke(messages) ?? Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(1);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            OnPublishBatch?.Invoke(messages) ?? Task.CompletedTask;

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(new ScheduledTransportResult(message.TokenId, Guid.CreateVersion7(), message.ScheduledEnqueueTimeUtc));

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
            OnRequest is not null
                ? OnRequest(_serializer, _registry, requestEnvelopeJsonUtf8)
                : throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            Task.FromResult(OpenStreamOverride?.Invoke(endpoint) ?? new IdleConsumeStream());

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class IdleConsumeStream : IBrokerConsumeStream
    {
        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.CompletedTask;
            yield break;
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FaultingStopStream(Exception stopException) : IBrokerConsumeStream
    {
        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.CompletedTask;
            yield break;
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.FromException(stopException);
    }

    private sealed record CapturedLogEntry(EventId EventId, LogLevel Level, string Message);

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        private readonly Lock _gate = new();
        private readonly List<CapturedLogEntry> _entries = [];

        public ILogger CreateLogger(string categoryName) => new CapturingLogger(this);

        public List<CapturedLogEntry> Snapshot()
        {
            lock (_gate)
            {
                return [.. _entries];
            }
        }

        public void Dispose()
        {
        }

        private void Add(CapturedLogEntry entry)
        {
            lock (_gate)
            {
                _entries.Add(entry);
            }
        }

        private sealed class CapturingLogger(CapturingLoggerProvider owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                owner.Add(new CapturedLogEntry(eventId, logLevel, formatter(state, exception)));
        }
    }
}
