using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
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
/// Regression unit tests for Client SDK &amp; Protocol Major items (#15–#22) in <c>docs/todo.md</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientAndProtocolMajorUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task AddRequestClientWiresScopedAndBusRequestClientsAndValidatesConfig()
    {
        var transport = new CapturingClientTransport();
        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        MessageEnvelope replyEnv = serializer.CreateEnvelope(new OrderQuoteReply(42m), registry, "svc");
        transport.NextRequestResponse = new BrokerRequestTransportResponse(false, serializer.SerializeEnvelope(replyEnv));

        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "req-client-test");
            cfg.AddRequestClient<OrderQuoteRequest>("billing-ep", TimeSpan.FromSeconds(12));

            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
                () => cfg.AddRequestClient<OrderQuoteRequest>("INVALID_ENDPOINT"));
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
                () => cfg.AddRequestClient<OrderQuoteRequest>("billing-ep", TimeSpan.Zero));
        });

        await using ServiceProvider sp = services.BuildServiceProvider();

        using (IServiceScope scope = sp.CreateScope())
        {
            IRequestClient<OrderQuoteRequest> scoped = scope.ServiceProvider.GetRequiredService<IRequestClient<OrderQuoteRequest>>();
            Response<OrderQuoteReply> resp = await scoped.GetResponseAsync<OrderQuoteReply>(
                new OrderQuoteRequest("ORD-1"),
                TestContext.CancellationToken);
            Assert.AreEqual(42m, resp.Message.Total);
        }

        IBus bus = sp.GetRequiredService<IBus>();
        IRequestClient<OrderQuoteRequest> fromBus = bus.CreateRequestClient<OrderQuoteRequest>();
        _ = await fromBus.GetResponseAsync<OrderQuoteReply>(new OrderQuoteRequest("ORD-2"), TestContext.CancellationToken);

        Assert.HasCount(2, transport.RequestCalls);
        Assert.IsTrue(transport.RequestCalls.All(c => c.Endpoint == "billing-ep" && c.Timeout == TimeSpan.FromSeconds(12)));
    }

    [TestMethod]
    public async Task HostedServiceCancelsInFlightDeliveriesBeforeDisposingDroppedStream()
    {
        var consumerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumerCancelledBeforeDispose = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var stream = new DroppingEventStream(consumerCancelledBeforeDispose);
        var transport = new SingleStreamTransport(stream);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(consumerStarted);
        services.AddSingleton(consumerCancelledBeforeDispose);
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "drop-cancel-client";
                o.ReconnectMinDelay = TimeSpan.FromMilliseconds(200);
                o.ReconnectMaxDelay = TimeSpan.FromMilliseconds(200);
            });
            cfg.ReceiveEndpoint("drop-ep", ep => ep.ConfigureConsumer<CancellableBlockingConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
        await hosted.StartAsync(TestContext.CancellationToken);

        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new PingCommand("hello"), registry, "app"));

        stream.PushEvent(new ConsumeServerEvent(
            ConsumeServerEventKind.Delivery,
            Delivery: new ReceivedClientDelivery(
                "del-drop-1",
                payload,
                new ServiceBrokerReceiveInfo("del-drop-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
                ExpectsResponse: false)));

        await consumerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Simulate abrupt stream failure -> hosted service must cancel the per-stream token and await cleanup before DisposeAsync.
        stream.FailStream(new IOException("Simulated gRPC reset."));

        bool cancelledCleanlyBeforeDispose = await consumerCancelledBeforeDispose.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsTrue(cancelledCleanlyBeforeDispose, "Consumer CancellationToken must cancel before broken stream is disposed.");

        await hosted.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task HostedServiceHandlesServerDrainingAndLeaseExtendedEvents()
    {
        var handledTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stream = new EventSequenceConsumeStream();
        var transport = new SingleStreamTransport(stream);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(handledTcs);
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "events-client");
            cfg.ReceiveEndpoint("events-ep", ep =>
            {
                ep.ConcurrencyLimit = 2;
                ep.ConfigureConsumer<FastPingConsumer>();
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
        await hosted.StartAsync(TestContext.CancellationToken);

        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new PingCommand("drain-check"), registry, "app"));

        DateTimeOffset now = DateTimeOffset.UtcNow;
        stream.PushEvent(new ConsumeServerEvent(ConsumeServerEventKind.ServerDraining, DrainingReason: "Rolling restart"));
        stream.PushEvent(new ConsumeServerEvent(
            ConsumeServerEventKind.LeaseExtended,
            DeliveryId: "del-evt-1",
            NewLeaseExpiresAt: now.AddSeconds(90)));
        stream.PushEvent(new ConsumeServerEvent(
            ConsumeServerEventKind.Delivery,
            Delivery: new ReceivedClientDelivery(
                "del-evt-1",
                payload,
                new ServiceBrokerReceiveInfo("del-evt-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, now.AddSeconds(30)),
                ExpectsResponse: false)));

        await handledTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        DeliverySettlementRequest settlement = await stream.FirstSettlement.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsTrue(settlement.IsAck);
        Assert.AreEqual(0, stream.CreditsGranted, "Credit replenishment must pause once ServerDraining has been received.");

        await hosted.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task GrpcBrokerTransportClampsTimeoutsUsesTimeProviderAndPreservesCustomHandler()
    {
        Assert.AreEqual(1, GrpcBrokerTransport.ComputeTimeoutMs(TimeSpan.Zero));
        Assert.AreEqual(int.MaxValue, GrpcBrokerTransport.ComputeTimeoutMs(TimeSpan.FromDays(40)));

        var fixedTime = new FixedTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 0, 0, TimeSpan.Zero));
        DateTime normalDeadline = GrpcBrokerTransport.ComputeGrpcDeadline(fixedTime, TimeSpan.FromSeconds(30));
        Assert.AreEqual(new DateTime(2026, 12, 7, 10, 0, 35, DateTimeKind.Utc), normalDeadline);

        DateTime cappedDeadline = GrpcBrokerTransport.ComputeGrpcDeadline(fixedTime, TimeSpan.FromDays(3_000_000));
        Assert.AreEqual(DateTime.SpecifyKind(DateTime.MaxValue, DateTimeKind.Utc), cappedDeadline);

        bool callbackRan = false;
        using var customHandler = new HttpClientHandler();
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5099"),
            ConfigureGrpcChannel = ch =>
            {
                callbackRan = true;
                ch.HttpHandler = customHandler;
            },
        };

        var transport = new GrpcBrokerTransport(options, fixedTime);
        await transport.DisposeAsync();
        Assert.IsTrue(callbackRan);
    }

    [TestMethod]
    public async Task BatchMetricsSpanCommitAndDownstreamBufferingEnforcesMaxBatchPayloadBytes()
    {
        const string epName = "batch-metrics-ep-19";
        long sentCount = 0;
        long publishedCount = 0;
        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            if (instrument.Name == "servicebroker.messages.sent")
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName && Equals(tag.Value, epName))
                    {
                        Interlocked.Add(ref sentCount, measurement);
                    }
                }
            }
            else if (instrument.Name == "servicebroker.messages.published")
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType
                        && Equals(tag.Value, "urn:message:servicebroker.net.tests.unit:batch-metrics-ping-command:v1"))
                    {
                        Interlocked.Add(ref publishedCount, measurement);
                    }
                }
            }
        });
        meterListener.Start();

        var activities = new ConcurrentQueue<Activity>();
        using var activityListener = new ActivityListener
        {
            ShouldListenTo = static s => s.Name == ServiceBrokerDiagnostics.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a =>
            {
                if (a.OperationName == $"send {epName}"
                    || a.OperationName == "publish urn:message:servicebroker.net.tests.unit:batch-metrics-ping-command:v1")
                {
                    activities.Enqueue(a);
                }
            },
        };
        ActivitySource.AddActivityListener(activityListener);

        var transport = new CapturingClientTransport { ThrowOnBatch = true };
        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ApplicationName = "batch-metrics-app";
                o.MaxBatchPayloadBytes = 1_500;
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        IBus bus = sp.GetRequiredService<IBus>();
        ISendEndpoint ep = await bus.GetSendEndpointAsync(epName, TestContext.CancellationToken);

        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(
            () => ep.SendBatchAsync([new BatchMetricsPingCommand("1"), new BatchMetricsPingCommand("2")], cancellationToken: TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(
            () => bus.PublishBatchAsync([new BatchMetricsPingCommand("1"), new BatchMetricsPingCommand("2")], cancellationToken: TestContext.CancellationToken));

        Assert.AreEqual(0, Interlocked.Read(ref sentCount), "Failed SendBatchAsync must not record sent metrics.");
        Assert.AreEqual(0, Interlocked.Read(ref publishedCount), "Failed PublishBatchAsync must not record published metrics.");
        Assert.AreEqual(2, activities.Count, "Each failing batch should emit exactly one batch Activity spanning the RPC call.");
        Assert.IsTrue(activities.All(static a => a.Status == ActivityStatusCode.Error));

        activities.Clear();
        transport.ThrowOnBatch = false;
        await ep.SendBatchAsync([new BatchMetricsPingCommand("3"), new BatchMetricsPingCommand("4")], cancellationToken: TestContext.CancellationToken);
        await bus.PublishBatchAsync([new BatchMetricsPingCommand("5"), new BatchMetricsPingCommand("6")], cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(2, Interlocked.Read(ref sentCount));
        Assert.AreEqual(2, Interlocked.Read(ref publishedCount));
        Assert.AreEqual(2, activities.Count);
        Assert.AreEqual(2, activities.First().GetTagItem("messaging.batch.message_count"));

        // Downstream buffering in ClientConsumeContext enforces cumulative MaxBatchPayloadBytes without emitting premature metrics.
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
        OutgoingMessagePipeline pipeline = sp.GetRequiredService<OutgoingMessagePipeline>();
        var outgoingBuffer = new AtomicOutgoingBuffer(config.Options.MaxBatchPayloadBytes);

        MessageEnvelope incomingEnv = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(
            new BatchMetricsPingCommand("in"),
            registry,
            "src");
        var consumeCtx = new ClientConsumeContext<BatchMetricsPingCommand>(
            new BatchMetricsPingCommand("in"),
            incomingEnv,
            new ServiceBrokerReceiveInfo("del-b", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            sp,
            pipeline,
            outgoingBuffer,
            expectsResponse: false,
            TestContext.CancellationToken);

        ISendEndpoint bufferedEp = await consumeCtx.GetSendEndpointAsync("downstream-ep", TestContext.CancellationToken);
        await bufferedEp.SendAsync(new BatchMetricsPingCommand("small-1"), TestContext.CancellationToken);

        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(
            () => consumeCtx.PublishAsync(new BatchMetricsPingCommand(new string('Z', 1_000)), TestContext.CancellationToken));
        Assert.HasCount(1, outgoingBuffer.SnapshotSends());
        Assert.IsEmpty(outgoingBuffer.SnapshotPublishes());
    }

    [TestMethod]
    public async Task RequestClientUpcastsRepliesAndNormalizesEmptyFaultFields()
    {
        var normalizedFault = new RequestFaultException(Guid.NewGuid(), " ", string.Empty, " ");
        Assert.AreEqual("UnknownException", normalizedFault.RemoteExceptionType);
        Assert.AreEqual("Remote consumer faulted without an error message.", normalizedFault.RemoteMessage);
        Assert.IsNull(normalizedFault.ErrorCode);

        var transport = new CapturingClientTransport();
        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "req-upcast-test");
            cfg.AddMessageUpcaster<ReplyV1ToV2Upcaster>();
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        var registry = new MessageTypeRegistry();

        // 1. V1 reply payload is upcasted to V2 before deserializing V2Reply.
        MessageEnvelope v1Reply = serializer.CreateEnvelope(new V1Reply("legacy"), registry, "responder");
        transport.NextRequestResponse = new BrokerRequestTransportResponse(false, serializer.SerializeEnvelope(v1Reply));

        IBus bus = sp.GetRequiredService<IBus>();
        IRequestClient<OrderQuoteRequest> client = bus.CreateRequestClient<OrderQuoteRequest>("quotes-ep");
        Response<V2Reply> upcasted = await client.GetResponseAsync<V2Reply>(
            new OrderQuoteRequest("ORD-UP"),
            TestContext.CancellationToken);
        Assert.AreEqual("legacy", upcasted.Message.NewText);

        // 2. Empty remote fault message/exception type produces RequestFaultException (not ArgumentException).
        var faultPayload = new RequestFaultPayload(Guid.NewGuid(), DateTimeOffset.UtcNow, string.Empty, string.Empty, null);
        MessageEnvelope faultEnvelope = new()
        {
            MessageId = Guid.NewGuid(),
            MessageType = "urn:message:servicebroker.net:request-fault:v1",
            MessageTypes = ["urn:message:servicebroker.net:request-fault:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "responder",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(faultPayload, typeof(RequestFaultPayload)),
        };
        transport.NextRequestResponse = new BrokerRequestTransportResponse(true, serializer.SerializeEnvelope(faultEnvelope));

        RequestFaultException ex = await Assert.ThrowsExactlyAsync<RequestFaultException>(
            () => client.GetResponseAsync<V2Reply>(new OrderQuoteRequest("ORD-FLT"), TestContext.CancellationToken));
        Assert.AreEqual("UnknownException", ex.RemoteExceptionType);
    }

    [TestMethod]
    public void SchemaVersionParsesFromUrnAndUpcasterTargetAndRollsBackOrphanedUrnOnFailure()
    {
        var attrV3 = new MessageTypeAttribute("urn:message:orders:item:v3");
        Assert.AreEqual(3, attrV3.Version);

        var registry = new MessageTypeRegistry();
        RegisteredMessageType reg = registry.Register<ExplicitV3Message>();
        Assert.AreEqual(3, reg.SchemaVersion);

        // Failed base/interface registration must roll back the child's _byUrn entry cleanly.
        registry.Register<CollidingBaseA>();
        Assert.ThrowsExactly<DuplicateMessageTypeException>(() => registry.Register<DerivedWithCollidingBaseB>());
        Assert.IsFalse(registry.TryGetClrType("urn:message:orders:derived-clean:v1", out _));

        // Direct multi-version jump upcaster sets SchemaVersion from target URN (v1 -> v4 => 4, not 2).
        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope v1 = serializer.CreateEnvelope(new JumpEventV1("e1"), registry, "app");
        var pipeline = new MessageUpcasterPipeline([new JumpV1ToV4Upcaster()]);
        MessageEnvelope v4 = pipeline.UpcastIfNeeded(v1);

        Assert.AreEqual("urn:message:orders:jump-event:v4", v4.MessageType);
        Assert.AreEqual(4, v4.SchemaVersion);
    }

    [TestMethod]
    public async Task ExponentialZeroMinIntervalProducesNonZeroDelaysAndIgnoredRedeliveryClassifiesNonRetryable()
    {
        var exp = new RetryConfigurator();
        exp.Exponential(4, TimeSpan.Zero, TimeSpan.FromSeconds(1), useJitter: false);
        RetryPolicyDefinition policy = exp.Build();

        Assert.IsTrue(policy.TryGetDelay(0, out TimeSpan d0) && d0 == TimeSpan.Zero);
        Assert.IsTrue(policy.TryGetDelay(1, out TimeSpan d1) && d1 > TimeSpan.Zero);
        Assert.IsTrue(policy.TryGetDelay(2, out TimeSpan d2) && d2 > d1);

        // Dispatcher classifying an ignored exception occurring during delayed redelivery (RedeliveryAttempt == 1).
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IBrokerGrpcTransport>(new CapturingClientTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "dlq-reason-test");
            cfg.ReceiveEndpoint("dlq-reason-ep", ep =>
            {
                ep.ConfigureConsumer<NonRetryableThrowingConsumer>();
                ep.UseImmediateRetry(r => r.Immediate(2).Ignore<InvalidOperationException>());
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(5)).Ignore<InvalidOperationException>());
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();

        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(
            serializer.CreateEnvelope(new PingCommand("poison"), registry, "app"));
        var redeliveredDelivery = new ReceivedClientDelivery(
            "del-nr-1",
            payload,
            new ServiceBrokerReceiveInfo("del-nr-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", RetryAttempt: 0, RedeliveryAttempt: 1, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(
            config.Endpoints.Single(),
            redeliveredDelivery,
            TestContext.CancellationToken);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, settlement.NackAction);
        Assert.AreEqual(DeadLetterReason.NonRetryableException, settlement.DeadLetterReason);
    }

    private sealed record OrderQuoteRequest(string OrderId);
    private sealed record OrderQuoteReply(decimal Total);
    private sealed record PingCommand(string Text);
    private sealed record BatchMetricsPingCommand(string Text);

    [MessageType("urn:message:orders:v1-reply:v1")]
    private sealed record V1Reply(string OldText);

    [MessageType("urn:message:orders:v2-reply:v2")]
    private sealed record V2Reply(string NewText);

    [MessageType("urn:message:orders:explicit-v3:v3")]
    private sealed record ExplicitV3Message(string Id);

    [MessageType("urn:message:orders:shared-base:v1")]
    private sealed record CollidingBaseA(string Id);

    [MessageType("urn:message:orders:shared-base:v1")]
    private class CollidingBaseB(string id)
    {
        public string Id { get; } = id;
    }

    [MessageType("urn:message:orders:derived-clean:v1")]
    private sealed class DerivedWithCollidingBaseB(string id) : CollidingBaseB(id);

    [MessageType("urn:message:orders:jump-event:v1")]
    private sealed record JumpEventV1(string Id);

    private sealed class ReplyV1ToV2Upcaster : IMessageUpcaster
    {
        public string SourceMessageType => "urn:message:orders:v1-reply:v1";
        public string TargetMessageType => "urn:message:orders:v2-reply:v2";

        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers)
        {
            var obj = payload.AsObject();
            obj["newText"] = obj["oldText"]?.GetValue<string>();
            obj.Remove("oldText");
            return obj;
        }
    }

    private sealed class JumpV1ToV4Upcaster : IMessageUpcaster
    {
        public string SourceMessageType => "urn:message:orders:jump-event:v1";
        public string TargetMessageType => "urn:message:orders:jump-event:v4";

        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers) => payload;
    }

    private sealed class CancellableBlockingConsumer(
        TaskCompletionSource started,
        TaskCompletionSource<bool> cancelledBeforeDispose) : IConsumer<PingCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<PingCommand> context, CancellationToken cancellationToken = default)
        {
            started.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                cancelledBeforeDispose.TrySetResult(true);
                throw;
            }
        }
    }

    private sealed class FastPingConsumer(TaskCompletionSource handled) : IConsumer<PingCommand>
    {
        public Task ConsumeAsync(ConsumeContext<PingCommand> context, CancellationToken cancellationToken = default)
        {
            handled.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class NonRetryableThrowingConsumer : IConsumer<PingCommand>
    {
        public Task ConsumeAsync(ConsumeContext<PingCommand> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Non-retryable schema error.");
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class CapturingClientTransport : IBrokerGrpcTransport
    {
        public List<(string? Endpoint, TimeSpan Timeout)> RequestCalls { get; } = [];
        public BrokerRequestTransportResponse? NextRequestResponse { get; set; }
        public bool ThrowOnBatch { get; set; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            ThrowOnBatch
                ? Task.FromException(new BrokerUnavailableException("Simulated batch send failure."))
                : Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(1);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            ThrowOnBatch
                ? Task.FromException(new BrokerUnavailableException("Simulated batch publish failure."))
                : Task.CompletedTask;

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
            return Task.FromResult(NextRequestResponse ?? new BrokerRequestTransportResponse(false, ReadOnlyMemory<byte>.Empty));
        }

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            Task.FromResult<IBrokerConsumeStream>(new EventSequenceConsumeStream());

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class SingleStreamTransport(IBrokerConsumeStream stream) : IBrokerGrpcTransport
    {
        private int _opened;

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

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

        public async Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            if (Interlocked.Exchange(ref _opened, 1) == 0)
            {
                return stream;
            }

            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            return stream;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DroppingEventStream(TaskCompletionSource<bool> cancelledBeforeDispose) : IBrokerConsumeStream
    {
        private readonly TaskCompletionSource<Exception> _failure = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ConcurrentQueue<ConsumeServerEvent> _events = new();
        private readonly SemaphoreSlim _signal = new(0);

        public void PushEvent(ConsumeServerEvent evt)
        {
            _events.Enqueue(evt);
            _signal.Release();
        }

        public void FailStream(Exception ex)
        {
            _failure.TrySetResult(ex);
            _signal.Release();
        }

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            while (true)
            {
                await _signal.WaitAsync(cancellationToken);
                if (_events.TryDequeue(out ConsumeServerEvent? evt))
                {
                    yield return evt;
                    continue;
                }

                if (_failure.Task.IsCompleted)
                {
                    throw await _failure.Task;
                }
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync()
        {
            // If consumer wasn't cancelled yet when DisposeAsync runs, record false.
            cancelledBeforeDispose.TrySetResult(false);
            _signal.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class EventSequenceConsumeStream : IBrokerConsumeStream
    {
        private readonly ConcurrentQueue<ConsumeServerEvent> _events = new();
        private readonly SemaphoreSlim _signal = new(0);
        private readonly TaskCompletionSource<DeliverySettlementRequest> _firstSettlement = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _creditsGranted;
        private int _completed;

        public int CreditsGranted => Volatile.Read(ref _creditsGranted);
        public Task<DeliverySettlementRequest> FirstSettlement => _firstSettlement.Task;

        public void PushEvent(ConsumeServerEvent evt)
        {
            _events.Enqueue(evt);
            _signal.Release();
        }

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            while (Volatile.Read(ref _completed) == 0 && !cancellationToken.IsCancellationRequested)
            {
                await _signal.WaitAsync(cancellationToken);
                while (_events.TryDequeue(out ConsumeServerEvent? evt))
                {
                    yield return evt;
                }
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            _firstSettlement.TrySetResult(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken)
        {
            Interlocked.Add(ref _creditsGranted, additionalCredits);
            return Task.CompletedTask;
        }

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            Interlocked.Exchange(ref _completed, 1);
            _signal.Release();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            Interlocked.Exchange(ref _completed, 1);
            _signal.Release();
            _signal.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
