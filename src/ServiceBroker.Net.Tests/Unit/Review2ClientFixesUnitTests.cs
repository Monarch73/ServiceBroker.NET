using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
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
/// Regression unit tests for Review #2 Client, Core, and CI fixes (Major #1–#6, Minor #9).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Review2ClientFixesUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task GrpcBrokerTransportCancelledRpcTranslatesToOperationCanceledException()
    {
        using var handler = new CancellingHttpHandler();
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5098"),
            ApplicationName = "cancel-rpc-test",
            ConfigureGrpcChannel = ch => ch.HttpHandler = handler,
        };

        await using var transport = new GrpcBrokerTransport(options, TimeProvider.System);
        var endpoint = new ClientEndpointRegistration(
            EndpointName: "orders",
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 3,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);
        var message = new OutgoingTransportMessage(
            "orders",
            null,
            ["urn:message:rev2:cmd:v1"],
            Encoding.UTF8.GetBytes("{}"));

        using var preCancelled = new CancellationTokenSource();
        await preCancelled.CancelAsync();

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.RegisterEndpointAsync(endpoint, preCancelled.Token));
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.SendAsync(message, preCancelled.Token));
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.SendBatchAsync([message], preCancelled.Token));
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.PublishAsync(message, preCancelled.Token));
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.PublishBatchAsync([message], preCancelled.Token));

        using var streamCancelCts = new CancellationTokenSource();
        handler.CancelOnSend = streamCancelCts;
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.OpenConsumeStreamAsync(endpoint, streamCancelCts.Token));

        using var longLivedCts = new CancellationTokenSource();
        using var handshakeCancelCts = new CancellationTokenSource();
        handler.CancelOnSend = handshakeCancelCts;
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.OpenConsumeStreamAsync(endpoint, longLivedCts.Token, handshakeCancelCts.Token));
        Assert.IsFalse(longLivedCts.IsCancellationRequested);
    }

    [TestMethod]
    public async Task UpcasterPipelineAndDispatcherWrapNonFatalExceptionsAsDeserializationFailed()
    {
        var registry = new MessageTypeRegistry();
        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope v1Envelope = serializer.CreateEnvelope(new Rev2EventV1("e-1"), registry, "caller");

        var pipeline = new MessageUpcasterPipeline([new ThrowingV1ToV2Upcaster()]);
        MessageSerializationException wrappedEx = Assert.ThrowsExactly<MessageSerializationException>(
            () => pipeline.UpcastIfNeeded(v1Envelope));
        Assert.IsInstanceOfType<InvalidOperationException>(wrappedEx.InnerException);
        Assert.Contains(nameof(ThrowingV1ToV2Upcaster), wrappedEx.Message, StringComparison.Ordinal);

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(new NoOpTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "upcast-dlq-test");
            cfg.AddMessageUpcaster<ThrowingV1ToV2Upcaster>();
            cfg.ReceiveEndpoint("rev2-ep", ep => ep.ConfigureConsumer<Rev2EventV2Consumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        ReadOnlyMemory<byte> body = serializer.SerializeEnvelope(v1Envelope);

        var delivery = new ReceivedClientDelivery(
            "del-upcast-fail",
            body,
            new ServiceBrokerReceiveInfo("del-upcast-fail", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(
            config.Endpoints[0],
            delivery,
            TestContext.CancellationToken);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, settlement.NackAction);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, settlement.DeadLetterReason);
        Assert.IsNotNull(settlement.FaultMessage);
        Assert.DoesNotContain("UpcasterSecret99", settlement.FaultMessage, StringComparison.Ordinal);
        Assert.Contains("Password=[REDACTED]", settlement.FaultMessage, StringComparison.Ordinal);

        // Custom serializer throwing a raw JsonException also settles cleanly as DeserializationFailed
        var jsonThrowingDispatcher = new MessageDispatcher(
            sp.GetRequiredService<IServiceScopeFactory>(),
            config,
            registry,
            new JsonExceptionThrowingSerializer(),
            sp.GetRequiredService<MessageUpcasterPipeline>(),
            NullLogger<MessageDispatcher>.Instance);

        DeliverySettlementRequest jsonFailSettlement = await jsonThrowingDispatcher.DispatchAsync(
            config.Endpoints[0],
            delivery,
            TestContext.CancellationToken);

        Assert.IsFalse(jsonFailSettlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, jsonFailSettlement.NackAction);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, jsonFailSettlement.DeadLetterReason);
    }

    [TestMethod]
    public async Task HostedServiceGracefulShutdownCancellingGrantCreditsLogsZeroDeliveryErrors()
    {
        var loggerProvider = new RecordingLoggerProvider();
        var grantCreditsEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stream = new CancellableGrantCreditsStream(grantCreditsEntered);
        var transport = new SingleStreamTestTransport(stream);

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "credit-cancel-test";
                o.ShutdownTimeout = TimeSpan.FromSeconds(5);
            });
            cfg.ReceiveEndpoint("credit-ep", ep => ep.ConfigureConsumer<ImmediateAckConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
        await hosted.StartAsync(TestContext.CancellationToken);

        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new Rev2Command("ok"), registry, "caller"));

        stream.PushDelivery(new ReceivedClientDelivery(
            "del-credit-1",
            payload,
            new ServiceBrokerReceiveInfo("del-credit-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false));

        await grantCreditsEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await hosted.StopAsync(TestContext.CancellationToken);

        Assert.IsFalse(
            loggerProvider.Entries.Any(static e => e.EventId.Id == 3003),
            "Graceful shutdown cancelling GrantCreditsAsync must not log EventId 3003 delivery processing errors.");
    }

    [TestMethod]
    public async Task GrpcBrokerConsumeStreamRejectsWritesAfterCompleteRequestsAndDisposeDoesNotDeadlock()
    {
        // 1. CompleteRequestsAsync causes subsequent writes to throw InvalidOperationException
        int disposedCount1 = 0;
        IBrokerConsumeStream consumeStream1 = CreateGrpcConsumeStream(
            onWriteAsync: static () => Task.CompletedTask,
            onDisposed: () => Interlocked.Increment(ref disposedCount1));
        await consumeStream1.CompleteRequestsAsync(TestContext.CancellationToken);

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => consumeStream1.GrantCreditsAsync(1, TestContext.CancellationToken));
        await consumeStream1.DisposeAsync();
        Assert.AreEqual(1, Volatile.Read(ref disposedCount1));

        // 2. Hung WriteAsync ignoring CancellationToken does not deadlock DisposeAsync
        var writeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHungWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int disposedCount2 = 0;
        IBrokerConsumeStream consumeStream2 = CreateGrpcConsumeStream(
            onWriteAsync: () =>
            {
                writeEntered.TrySetResult();
                return releaseHungWrite.Task;
            },
            onDisposed: () => Interlocked.Increment(ref disposedCount2));

        Task inFlightWrite = consumeStream2.GrantCreditsAsync(1, TestContext.CancellationToken);
        await writeEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        await consumeStream2.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.AreEqual(1, Volatile.Read(ref disposedCount2));

        releaseHungWrite.TrySetResult();
        await inFlightWrite.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task HostedServiceStopAsyncDoesNotHangOnHungReconnectOrUncooperativeConsumer()
    {
        // Part A: Hung OpenConsumeStreamAsync during reconnect does not hang StopAsync, and late stream is disposed
        var initialStream = new FailingAfterStartStream();
        var lateOpenTcs = new TaskCompletionSource<IBrokerConsumeStream>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reconnectEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reconnectTransport = new HungReconnectTransport(initialStream, lateOpenTcs.Task, reconnectEntered);

        var servicesA = new ServiceCollection();
        servicesA.AddLogging();
        servicesA.AddSingleton<IBrokerGrpcTransport>(reconnectTransport);
        servicesA.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "hung-reconnect-test";
                o.ReconnectMinDelay = TimeSpan.FromMilliseconds(10);
                o.ReconnectMaxDelay = TimeSpan.FromMilliseconds(20);
            });
            cfg.ReceiveEndpoint("reconn-ep", ep => ep.ConfigureConsumer<ImmediateAckConsumer>());
        });

        await using (ServiceProvider spA = servicesA.BuildServiceProvider())
        {
            ServiceBrokerClientHostedService hostedA = spA.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
            await hostedA.StartAsync(TestContext.CancellationToken);
            initialStream.FailNow();
            await reconnectEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

            await hostedA.StopAsync(TestContext.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        }

        var lateStream = new DisposableTrackingStream();
        lateOpenTcs.TrySetResult(lateStream);
        await lateStream.DisposedTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Part B: Non-cooperative consumer ignoring CancellationToken does not hang StopAsync
        var consumerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConsumer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var uncoopStream = new SingleDeliveryStream();
        var uncoopTransport = new SingleStreamTestTransport(uncoopStream);

        var servicesB = new ServiceCollection();
        servicesB.AddLogging();
        servicesB.AddSingleton(new UncooperativeConsumerGate(consumerStarted, releaseConsumer));
        servicesB.AddSingleton<IBrokerGrpcTransport>(uncoopTransport);
        servicesB.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "uncoop-stop-test";
                o.ShutdownTimeout = TimeSpan.FromMilliseconds(50);
            });
            cfg.ReceiveEndpoint("uncoop-ep", ep => ep.ConfigureConsumer<UncooperativeConsumer>());
        });

        try
        {
            await using ServiceProvider spB = servicesB.BuildServiceProvider();
            ServiceBrokerClientHostedService hostedB = spB.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
            await hostedB.StartAsync(TestContext.CancellationToken);

            var serializer = (SystemTextJsonMessageSerializer)spB.GetRequiredService<IMessageSerializer>();
            MessageTypeRegistry registry = spB.GetRequiredService<MessageTypeRegistry>();
            ReadOnlyMemory<byte> body = serializer.SerializeEnvelope(
                serializer.CreateEnvelope(new Rev2Command("hang"), registry, "caller"));

            uncoopStream.PushDelivery(new ReceivedClientDelivery(
                "del-uncoop-1",
                body,
                new ServiceBrokerReceiveInfo("del-uncoop-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
                ExpectsResponse: false));

            await consumerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            await hostedB.StopAsync(TestContext.CancellationToken).WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
        }
        finally
        {
            releaseConsumer.TrySetResult();
        }
    }

    [TestMethod]
    public async Task ReconnectedStreamLifetimeTokenSurvivesStopAcceptingAndAllowsInFlightAckBeforeAbort()
    {
        var initialStream = new FailingAfterStartStream();
        var reconnectedStream = new AckTrackingConsumeStream();
        var transport = new ReconnectTokenTrackingTransport(initialStream, reconnectedStream);
        var consumerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConsumer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new UncooperativeConsumerGate(consumerStarted, releaseConsumer);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(gate);
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "reconn-graceful-drain";
                o.ReconnectMinDelay = TimeSpan.FromMilliseconds(10);
                o.ReconnectMaxDelay = TimeSpan.FromMilliseconds(20);
                o.ShutdownTimeout = TimeSpan.FromSeconds(5);
            });
            cfg.ReceiveEndpoint("reconn-drain-ep", ep => ep.ConfigureConsumer<CancellableGateConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
        await hosted.StartAsync(TestContext.CancellationToken);

        initialStream.FailNow();
        await transport.ReconnectedSignal.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        Assert.IsTrue(transport.ReconnectedStreamLifetimeToken.CanBeCanceled);
        Assert.IsFalse(transport.ReconnectedStreamLifetimeToken.IsCancellationRequested);
        Assert.IsTrue(transport.ReconnectedHandshakeToken.CanBeCanceled);
        Assert.IsFalse(transport.ReconnectedHandshakeToken.IsCancellationRequested);

        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new Rev2Command("in-flight-after-reconnect"), registry, "caller"));

        reconnectedStream.PushDelivery(new ReceivedClientDelivery(
            "del-reconn-1",
            payload,
            new ServiceBrokerReceiveInfo("del-reconn-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false));

        await consumerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        Task stopTask = hosted.StopAsync(TestContext.CancellationToken);
        await reconnectedStream.DrainSentSignal.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        Assert.IsTrue(
            transport.ReconnectedHandshakeToken.IsCancellationRequested,
            "stopAcceptingToken (handshake cancellation token) must cancel when StopAsync begins.");
        Assert.IsFalse(
            transport.ReconnectedStreamLifetimeToken.IsCancellationRequested,
            "abortExecutionToken (stream lifetime token) must NOT cancel on StopAsync start so in-flight deliveries can drain and ACK.");

        releaseConsumer.TrySetResult();

        DeliverySettlementRequest settlement = await reconnectedStream.SettlementTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsTrue(settlement.IsAck);
        Assert.AreEqual("del-reconn-1", settlement.DeliveryId);

        await stopTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsTrue(
            transport.ReconnectedStreamLifetimeToken.IsCancellationRequested,
            "abortExecutionToken must cancel during session finalization after StopAsync completes.");
    }

    [TestMethod]
    public async Task ClientConsumeContextConcurrentDownstreamBufferingIsThreadSafeAndEnforcesBatchLimit()
    {
        // 1. Concurrent Task.WhenAll sends & publishes inside a consumer via MessageDispatcher buffer all messages safely
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(new NoOpTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "concurrent-ctx-test";
                o.MaxBatchPayloadBytes = 1024 * 1024;
            });
            cfg.ReceiveEndpoint("concurrent-ep", ep => ep.ConfigureConsumer<ConcurrentFanoutConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();

        ReadOnlyMemory<byte> triggerBytes = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new Rev2Command("fanout"), registry, "caller"));
        var delivery = new ReceivedClientDelivery(
            "del-conc-1",
            triggerBytes,
            new ServiceBrokerReceiveInfo("del-conc-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(
            config.Endpoints[0],
            delivery,
            TestContext.CancellationToken);

        Assert.IsTrue(settlement.IsAck);
        Assert.IsNotNull(settlement.DownstreamSends);
        Assert.IsNotNull(settlement.DownstreamPublishes);
        Assert.HasCount(20, settlement.DownstreamSends);
        Assert.HasCount(20, settlement.DownstreamPublishes);

        // 2. Concurrent buffering respects MaxBatchPayloadBytes atomically & concurrent RespondAsync prevents double-reply race
        ClientConfigurationSnapshot tightConfig = config with
        {
            Options = new ServiceBrokerClientOptions
            {
                ApplicationName = "tight-concurrent",
                MaxBatchPayloadBytes = 2_500,
            },
        };
        var outgoingBuffer = new AtomicOutgoingBuffer(tightConfig.Options.MaxBatchPayloadBytes);

        MessageEnvelope reqEnv = serializer.CreateEnvelope(
            new Rev2Command("req"),
            registry,
            "caller") with
        { ResponseService = "//servicebroker.net/services/reply" };

        var tightPipeline = new OutgoingMessagePipeline(
            sp.GetRequiredService<IServiceScopeFactory>(),
            tightConfig,
            registry,
            serializer,
            TimeProvider.System);
        var ctx = new ClientConsumeContext<Rev2Command>(
            new Rev2Command("req"),
            reqEnv,
            new ServiceBrokerReceiveInfo("del-conc-2", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            sp,
            tightPipeline,
            outgoingBuffer,
            expectsResponse: true,
            TestContext.CancellationToken);

        ISendEndpoint downstreamEp = await ctx.GetSendEndpointAsync("downstream", TestContext.CancellationToken);
        Task[] publishTasks = Enumerable.Range(0, 10)
            .Select(i => i % 2 == 0
                ? ctx.PublishAsync(new Rev2Command($"msg-{i}-{new string('X', 200)}"), TestContext.CancellationToken)
                : downstreamEp.SendAsync(new Rev2Command($"msg-{i}-{new string('X', 200)}"), TestContext.CancellationToken))
            .ToArray();

        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(() => Task.WhenAll(publishTasks));
        int totalBufferedBytes = outgoingBuffer.SnapshotSends().Sum(static m => m.EnvelopeJsonUtf8.Length)
            + outgoingBuffer.SnapshotPublishes().Sum(static m => m.EnvelopeJsonUtf8.Length);
        Assert.IsLessThanOrEqualTo(2_500, totalBufferedBytes);
        Assert.AreEqual(totalBufferedBytes, outgoingBuffer.TotalBufferedBytes);

        // Concurrent RespondAsync: reset buffers with higher limit and race two replies
        outgoingBuffer.Clear();
        ClientConfigurationSnapshot replyConfig = config with
        {
            Options = new ServiceBrokerClientOptions
            {
                ApplicationName = "reply-race",
                MaxBatchPayloadBytes = 1024 * 1024,
            },
        };
        var replyBuffer = new AtomicOutgoingBuffer(replyConfig.Options.MaxBatchPayloadBytes);
        var replyPipeline = new OutgoingMessagePipeline(
            sp.GetRequiredService<IServiceScopeFactory>(),
            replyConfig,
            registry,
            serializer,
            TimeProvider.System);
        var replyCtx = new ClientConsumeContext<Rev2Command>(
            new Rev2Command("req"),
            reqEnv,
            new ServiceBrokerReceiveInfo("del-conc-3", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            sp,
            replyPipeline,
            replyBuffer,
            expectsResponse: true,
            TestContext.CancellationToken);

        Task r1 = replyCtx.RespondAsync(new Rev2Command("r1"), TestContext.CancellationToken);
        Task r2 = replyCtx.RespondAsync(new Rev2Command("r2"), TestContext.CancellationToken);
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() => Task.WhenAll(r1, r2));
        Assert.IsTrue(replyBuffer.ResponseEnvelopeBytes.HasValue);
    }

    [TestMethod]
    public void AddServiceBrokerClientValidatesOptionBoundsFailFast()
    {
        AssertInvalidClientConfig(o => o.MaxMessageSizeBytes = 0);
        AssertInvalidClientConfig(o => o.MaxMessageSizeBytes = -10);
        AssertInvalidClientConfig(o => o.MaxBatchPayloadBytes = 0);
        AssertInvalidClientConfig(o => o.MaxBatchPayloadBytes = -1);
        AssertInvalidClientConfig(o => o.ShutdownTimeout = TimeSpan.Zero);
        AssertInvalidClientConfig(o => o.ShutdownTimeout = TimeSpan.FromSeconds(-1));
        AssertInvalidClientConfig(o => o.DefaultRequestTimeout = TimeSpan.Zero);
        AssertInvalidClientConfig(o => o.DefaultRequestTimeout = TimeSpan.FromMilliseconds(-5));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
        {
            var services = new ServiceCollection();
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ApplicationName = "bounds-ep");
                cfg.ReceiveEndpoint("ep-zero", ep => ep.ReceiveWaitTimeout = TimeSpan.Zero);
            });
        });

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
        {
            var services = new ServiceCollection();
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o => o.ApplicationName = "bounds-ep-neg");
                cfg.ReceiveEndpoint("ep-neg", ep => ep.ReceiveWaitTimeout = TimeSpan.FromSeconds(-1));
            });
        });
    }

    private static void AssertInvalidClientConfig(Action<ServiceBrokerClientOptions> configureInvalid)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
        {
            var services = new ServiceCollection();
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(o =>
                {
                    o.ApplicationName = "bounds-test";
                    configureInvalid(o);
                });
            });
        });
    }

    [MessageType("urn:message:rev2:cmd:v1")]
    private sealed record Rev2Command(string Value);

    [MessageType("urn:message:rev2:evt:v1")]
    private sealed record Rev2EventV1(string Id);

    [MessageType("urn:message:rev2:evt:v2")]
    private sealed record Rev2EventV2(string Id);

    private sealed class ThrowingV1ToV2Upcaster : IMessageUpcaster
    {
        public string SourceMessageType => "urn:message:rev2:evt:v1";
        public string TargetMessageType => "urn:message:rev2:evt:v2";

        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers) =>
            throw new InvalidOperationException("Corrupt upcast Password=\"UpcasterSecret99\"");
    }

    private sealed class Rev2EventV2Consumer : IConsumer<Rev2EventV2>
    {
        public Task ConsumeAsync(ConsumeContext<Rev2EventV2> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ImmediateAckConsumer : IConsumer<Rev2Command>
    {
        public Task ConsumeAsync(ConsumeContext<Rev2Command> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed record UncooperativeConsumerGate(TaskCompletionSource Started, TaskCompletionSource Release);

    private sealed class UncooperativeConsumer(UncooperativeConsumerGate gate) : IConsumer<Rev2Command>
    {
        public Task ConsumeAsync(ConsumeContext<Rev2Command> context, CancellationToken cancellationToken = default)
        {
            gate.Started.TrySetResult();
            return gate.Release.Task;
        }
    }

    private sealed class CancellableGateConsumer(UncooperativeConsumerGate gate) : IConsumer<Rev2Command>
    {
        public Task ConsumeAsync(ConsumeContext<Rev2Command> context, CancellationToken cancellationToken = default)
        {
            gate.Started.TrySetResult();
            return gate.Release.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class ConcurrentFanoutConsumer : IConsumer<Rev2Command>
    {
        public async Task ConsumeAsync(ConsumeContext<Rev2Command> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint ep = await context.GetSendEndpointAsync("downstream-cmd", cancellationToken);
            Task[] tasks = Enumerable.Range(0, 20)
                .SelectMany(i => new[]
                {
                    ep.SendAsync(new Rev2Command($"s-{i}"), cancellationToken),
                    context.PublishAsync(new Rev2Command($"p-{i}"), cancellationToken),
                })
                .ToArray();
            await Task.WhenAll(tasks);
        }
    }

    private sealed class JsonExceptionThrowingSerializer : IMessageSerializer
    {
        public string ContentType => SystemTextJsonMessageSerializer.DefaultContentType;
        public ReadOnlyMemory<byte> SerializeEnvelope(MessageEnvelope envelope) => ReadOnlyMemory<byte>.Empty;
        public MessageEnvelope DeserializeEnvelope(ReadOnlyMemory<byte> body) => throw new JsonException("Malformed JSON frame.");
        public JsonElement SerializePayload(object message, Type messageType) => default;
        public object DeserializePayload(JsonElement payload, Type targetType) => new Rev2EventV2("x");
    }

    private sealed class CancellingHttpHandler : HttpMessageHandler
    {
        public CancellationTokenSource? CancelOnSend { get; set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            CancelOnSend?.Cancel();
            return Task.FromCanceled<HttpResponseMessage>(
                cancellationToken.IsCancellationRequested ? cancellationToken : new CancellationToken(canceled: true));
        }
    }

    private sealed class NoOpTransport : IBrokerGrpcTransport
    {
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
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class SingleStreamTestTransport(IBrokerConsumeStream stream) : IBrokerGrpcTransport
    {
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
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            Task.FromResult(stream);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class CancellableGrantCreditsStream(TaskCompletionSource grantCreditsEntered) : IBrokerConsumeStream
    {
        private readonly Channel<ReceivedClientDelivery> _deliveries = Channel.CreateUnbounded<ReceivedClientDelivery>();

        public void PushDelivery(ReceivedClientDelivery delivery) => _deliveries.Writer.TryWrite(delivery);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ReceivedClientDelivery delivery in _deliveries.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return new ConsumeServerEvent(ConsumeServerEventKind.Delivery, Delivery: delivery);
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken)
        {
            grantCreditsEntered.TrySetResult();
            return Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            _deliveries.Writer.TryComplete();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            _deliveries.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SingleDeliveryStream : IBrokerConsumeStream
    {
        private readonly Channel<ReceivedClientDelivery> _deliveries = Channel.CreateUnbounded<ReceivedClientDelivery>();

        public void PushDelivery(ReceivedClientDelivery delivery) => _deliveries.Writer.TryWrite(delivery);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ReceivedClientDelivery delivery in _deliveries.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return new ConsumeServerEvent(ConsumeServerEventKind.Delivery, Delivery: delivery);
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            _deliveries.Writer.TryComplete();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            _deliveries.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ReconnectTokenTrackingTransport(
        IBrokerConsumeStream initialStream,
        IBrokerConsumeStream reconnectedStream) : IBrokerGrpcTransport
    {
        private int _opened;

        public TaskCompletionSource ReconnectedSignal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public CancellationToken ReconnectedStreamLifetimeToken { get; private set; }
        public CancellationToken ReconnectedHandshakeToken { get; private set; }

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
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            if (Interlocked.Exchange(ref _opened, 1) == 0)
            {
                return Task.FromResult(initialStream);
            }

            ReconnectedStreamLifetimeToken = cancellationToken;
            ReconnectedHandshakeToken = handshakeCancellationToken;
            ReconnectedSignal.TrySetResult();
            return Task.FromResult(reconnectedStream);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class AckTrackingConsumeStream : IBrokerConsumeStream
    {
        private readonly Channel<ReceivedClientDelivery> _deliveries = Channel.CreateUnbounded<ReceivedClientDelivery>();
        private readonly TaskCompletionSource<DeliverySettlementRequest> _settlement = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource DrainSentSignal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task<DeliverySettlementRequest> SettlementTask => _settlement.Task;

        public void PushDelivery(ReceivedClientDelivery delivery) => _deliveries.Writer.TryWrite(delivery);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ReceivedClientDelivery delivery in _deliveries.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return new ConsumeServerEvent(ConsumeServerEventKind.Delivery, Delivery: delivery);
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            _settlement.TrySetResult(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken)
        {
            DrainSentSignal.TrySetResult();
            return Task.CompletedTask;
        }

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            _deliveries.Writer.TryComplete();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            _deliveries.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class HungReconnectTransport(
        IBrokerConsumeStream initialStream,
        Task<IBrokerConsumeStream> lateOpenTask,
        TaskCompletionSource reconnectEntered) : IBrokerGrpcTransport
    {
        private int _opened;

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
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            if (Interlocked.Exchange(ref _opened, 1) == 0)
            {
                return Task.FromResult(initialStream);
            }

            reconnectEntered.TrySetResult();
            return lateOpenTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FailingAfterStartStream : IBrokerConsumeStream
    {
        private readonly TaskCompletionSource _failSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _failed;

        public void FailNow()
        {
            Interlocked.Exchange(ref _failed, 1);
            _failSignal.TrySetResult();
        }

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await _failSignal.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            if (Volatile.Read(ref _failed) != 0)
            {
                throw new IOException("Simulated stream drop.");
            }

            yield break;
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DisposableTrackingStream : IBrokerConsumeStream
    {
        private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task DisposedTask => _disposed.Task;

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.CompletedTask;
            yield break;
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync()
        {
            _disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private static IBrokerConsumeStream CreateGrpcConsumeStream(Func<Task> onWriteAsync, Action onDisposed)
    {
        Type callType = typeof(GrpcBrokerConsumeStream)
            .GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)[0]
            .GetParameters()[0]
            .ParameterType;
        Type[] typeArgs = callType.GetGenericArguments();

        MethodInfo genericFactory = typeof(Review2ClientFixesUnitTests)
            .GetMethod(nameof(CreateGrpcConsumeStreamCore), BindingFlags.Static | BindingFlags.NonPublic)!
            .MakeGenericMethod(typeArgs[0], typeArgs[1]);

        return (IBrokerConsumeStream)genericFactory.Invoke(null, [onWriteAsync, onDisposed])!;
    }

    private static GrpcBrokerConsumeStream CreateGrpcConsumeStreamCore<TReq, TRes>(
        Func<Task> onWriteAsync,
        Action onDisposed)
    {
        var call = new AsyncDuplexStreamingCall<TReq, TRes>(
            new DelegateClientStreamWriter<TReq>(onWriteAsync),
            new EmptyServerStreamReader<TRes>(),
            Task.FromResult(new Metadata()),
            static () => Status.DefaultSuccess,
            static () => new Metadata(),
            onDisposed);

        return (GrpcBrokerConsumeStream)Activator.CreateInstance(
            typeof(GrpcBrokerConsumeStream),
            call)!;
    }

    private sealed class DelegateClientStreamWriter<T>(Func<Task> onWriteAsync) : IClientStreamWriter<T>
    {
        public WriteOptions? WriteOptions { get; set; }
        public Task CompleteAsync() => Task.CompletedTask;
        public Task WriteAsync(T message) => onWriteAsync();
        public Task WriteAsync(T message, CancellationToken cancellationToken) => onWriteAsync();
    }

    private sealed class EmptyServerStreamReader<T> : IAsyncStreamReader<T>
    {
        public T Current => default!;
        public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromResult(false);
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new RecordingLogger(Entries);

        public void Dispose()
        {
        }

        private sealed class RecordingLogger(ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId, formatter(state, exception)));
        }
    }
}
