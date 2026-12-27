using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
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
/// Phase 8 unit tests covering <c>FR-046</c> (automatic <c>DeliveryHeartbeat</c> timer &amp; opt-out),
/// <c>FR-047</c> (<c>SendBatchAsync</c>, <c>PublishBatchAsync</c>, consumer batch buffering &amp; failure discard),
/// and <c>MaxBatchPayloadBytes</c> guards.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase8TransactionsAndLeaseUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task SendBatchAndPublishBatchHandleEmptyRunFiltersEnforceSizeLimitAndBufferInsideConsumer()
    {
        var transport = new BatchRecordingTransport();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "batch-unit";
                opt.MaxBatchPayloadBytes = 2_048;
            });
            cfg.ReceiveEndpoint("fanout-consumer", ep => ep.ConfigureConsumer<BatchForwardingConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        IBus bus = provider.GetRequiredService<IBus>();
        ISendEndpoint orders = await bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);

        // 1. Empty batches emit zero RPCs
        await orders.SendBatchAsync<BatchItem>([], cancellationToken: TestContext.CancellationToken);
        await bus.PublishBatchAsync<BatchItem>([], cancellationToken: TestContext.CancellationToken);
        Assert.AreEqual(0, transport.SendBatches.Count);
        Assert.AreEqual(0, transport.PublishBatches.Count);

        // 2. Non-empty SendBatchAsync & PublishBatchAsync transmit in single batch RPCs
        await orders.SendBatchAsync(
            [new BatchItem("A"), new BatchItem("B"), new BatchItem("C")],
            ctx => ctx.Headers["x-batch"] = "yes",
            TestContext.CancellationToken);

        Assert.AreEqual(1, transport.SendBatches.Count);
        Assert.AreEqual(3, transport.SendBatches[0].Count);

        await bus.PublishBatchAsync(
            [new BatchItem("E1"), new BatchItem("E2")],
            ctx => ctx.PartitionKey = "p1",
            TestContext.CancellationToken);

        Assert.AreEqual(1, transport.PublishBatches.Count);
        Assert.AreEqual(2, transport.PublishBatches[0].Count);

        // 3. Exceeding MaxBatchPayloadBytes throws MessageTooLargeException before touching transport
        BatchItem[] oversized = Enumerable.Range(0, 15).Select(i => new BatchItem(new string('X', 250) + i)).ToArray();
        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(async () =>
            await orders.SendBatchAsync(oversized, cancellationToken: TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(async () =>
            await bus.PublishBatchAsync(oversized, cancellationToken: TestContext.CancellationToken));

        // 4. Inside consumer: SendBatchAsync & PublishBatchAsync buffer atomically onto DeliveryAck
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        ReadOnlyMemory<byte> triggerBytes = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new BatchItem("TRIGGER"), registry, "caller"));
        var delivery = new ReceivedClientDelivery(
            "del-batch-1",
            triggerBytes,
            new ServiceBrokerReceiveInfo("del-batch-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest ack = await dispatcher.DispatchAsync(config.Endpoints[0], delivery, TestContext.CancellationToken);
        Assert.IsTrue(ack.IsAck);
        Assert.IsNotNull(ack.DownstreamSends);
        Assert.AreEqual(2, ack.DownstreamSends.Count);
        Assert.IsNotNull(ack.DownstreamPublishes);
        Assert.AreEqual(2, ack.DownstreamPublishes.Count);
    }

    [TestMethod]
    public async Task DeliveryHeartbeatLoopSendsPeriodicHeartbeatsWhileConsumerRunsAndStopsOnSettle()
    {
        var heartbeatGate = new HeartbeatGate();
        var transport = new HeartbeatTestTransport(heartbeatGate);
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(heartbeatGate);
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "hb-unit";
                opt.DeliveryLeaseHeartbeatInterval = TimeSpan.FromMilliseconds(20);
            });
            cfg.ReceiveEndpoint("slow-ep", ep => ep.ConfigureConsumer<HeartbeatGatedConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        ServiceBrokerClientHostedService hosted = provider
            .GetServices<Microsoft.Extensions.Hosting.IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        try
        {
            ReadOnlyMemory<byte> body = serializer.SerializeEnvelope(
                ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new BatchItem("SLOW-HB"), registry, "caller"));

            transport.Stream!.Push(new ReceivedClientDelivery(
                "del-hb-1",
                body,
                new ServiceBrokerReceiveInfo("del-hb-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(5)),
                ExpectsResponse: false));

            DeliverySettlementRequest settled = await transport.Stream.WaitSettlementAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.IsTrue(settled.IsAck);
            Assert.IsGreaterThanOrEqualTo(
                2,
                transport.Stream.Heartbeats.Count,
                $"Expected >= 2 heartbeats before consumer released (actual: {transport.Stream.Heartbeats.Count}).");
            Assert.IsTrue(transport.Stream.Heartbeats.All(static id => id == "del-hb-1"));
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task DeliveryHeartbeatLoopOptOutWithInfiniteTimeSpanEmitsZeroHeartbeats()
    {
        var timeProvider = new RecordingTimerTimeProvider(new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero));
        var transport = new HeartbeatTestTransport(new HeartbeatGate());
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "hb-optout-unit";
                opt.DeliveryLeaseHeartbeatInterval = Timeout.InfiniteTimeSpan;
            });
            cfg.ReceiveEndpoint("optout-ep", ep => ep.ConfigureConsumer<OptOutDelayConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        ServiceBrokerClientHostedService hosted = provider
            .GetServices<Microsoft.Extensions.Hosting.IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        try
        {
            ReadOnlyMemory<byte> body = serializer.SerializeEnvelope(
                ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new BatchItem("OPTOUT"), registry, "caller"));

            transport.Stream!.Push(new ReceivedClientDelivery(
                "del-hb-optout",
                body,
                new ServiceBrokerReceiveInfo("del-hb-optout", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(5)),
                ExpectsResponse: false));

            DeliverySettlementRequest settled = await transport.Stream.WaitSettlementAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.IsTrue(settled.IsAck);
            Assert.IsEmpty(transport.Stream.Heartbeats);
            Assert.AreEqual(0, timeProvider.TimerCount, "No heartbeat timer should be scheduled when DeliveryLeaseHeartbeatInterval is Timeout.InfiniteTimeSpan.");
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task LeaseExtendedReceivedBeforeDeliveryIsPreservedOverShorterInitialLease()
    {
        var fixedNow = new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero);
        var timeProvider = new RecordingTimerTimeProvider(fixedNow);
        var stream = new LeaseEventConsumeStream();
        var transport = new SingleEventStreamTransport(stream);

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "lease-ext-unit";
                opt.DeliveryLeaseHeartbeatInterval = TimeSpan.FromSeconds(11);
            });
            cfg.ReceiveEndpoint("lease-ext-ep", ep => ep.ConfigureConsumer<WaitForTimerConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        ServiceBrokerClientHostedService hosted = provider
            .GetServices<Microsoft.Extensions.Hosting.IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        try
        {
            ReadOnlyMemory<byte> body = serializer.SerializeEnvelope(
                ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new BatchItem("LEASE-EXT"), registry, "caller"));

            stream.PushEvent(new ConsumeServerEvent(
                ConsumeServerEventKind.LeaseExtended,
                DeliveryId: "del-ext-1",
                NewLeaseExpiresAt: fixedNow.AddSeconds(120)));
            stream.PushEvent(new ConsumeServerEvent(
                ConsumeServerEventKind.Delivery,
                Delivery: new ReceivedClientDelivery(
                    "del-ext-1",
                    body,
                    new ServiceBrokerReceiveInfo("del-ext-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, fixedNow.AddMilliseconds(400)),
                    ExpectsResponse: false)));

            DeliverySettlementRequest settled = await stream.WaitSettlementAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.IsTrue(settled.IsAck);

            TimeSpan scheduledDueTime = await timeProvider.FirstTimerDueTime.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.AreEqual(
                TimeSpan.FromSeconds(11),
                scheduledDueTime,
                "RegisterDelivery must preserve the earlier extended lease (120s) instead of overwriting it with the shorter initial lease (400ms).");
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [MessageType("urn:message:tx8:batch-item:v1")]
    private sealed record BatchItem(string Value);

    private sealed class BatchForwardingConsumer : IConsumer<BatchItem>
    {
        public async Task ConsumeAsync(ConsumeContext<BatchItem> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint ep = await context.GetSendEndpointAsync("downstream-cmd", cancellationToken);
            await ep.SendBatchAsync([new BatchItem("S1"), new BatchItem("S2")], cancellationToken: cancellationToken);
            await context.PublishBatchAsync([new BatchItem("P1"), new BatchItem("P2")], cancellationToken: cancellationToken);
        }
    }

    private sealed class HeartbeatGate
    {
        private readonly TaskCompletionSource _twoHeartbeatsObserved = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task TwoHeartbeatsObserved => _twoHeartbeatsObserved.Task;

        public void ReleaseIfReady(int count)
        {
            if (count >= 2)
            {
                _twoHeartbeatsObserved.TrySetResult();
            }
        }
    }

    private sealed class HeartbeatGatedConsumer(HeartbeatGate gate) : IConsumer<BatchItem>
    {
        public Task ConsumeAsync(ConsumeContext<BatchItem> context, CancellationToken cancellationToken = default) =>
            gate.TwoHeartbeatsObserved.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
    }

    private sealed class OptOutDelayConsumer : IConsumer<BatchItem>
    {
        public Task ConsumeAsync(ConsumeContext<BatchItem> context, CancellationToken cancellationToken = default) =>
            Task.Delay(TimeSpan.FromMilliseconds(50), cancellationToken);
    }

    private sealed class WaitForTimerConsumer(TimeProvider timeProvider) : IConsumer<BatchItem>
    {
        public async Task ConsumeAsync(ConsumeContext<BatchItem> context, CancellationToken cancellationToken = default)
        {
            var recording = (RecordingTimerTimeProvider)timeProvider;
            _ = await recording.FirstTimerDueTime.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        }
    }

    private sealed class RecordingTimerTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        private readonly TaskCompletionSource<TimeSpan> _firstTimerDueTime = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _timerCount;

        public int TimerCount => Volatile.Read(ref _timerCount);
        public Task<TimeSpan> FirstTimerDueTime => _firstTimerDueTime.Task;

        public override DateTimeOffset GetUtcNow() => utcNow;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Interlocked.Increment(ref _timerCount);
            _firstTimerDueTime.TrySetResult(dueTime);
            return System.CreateTimer(callback, state, dueTime, period);
        }
    }

    private sealed class SingleEventStreamTransport(IBrokerConsumeStream stream) : IBrokerGrpcTransport
    {
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotImplementedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            Task.FromResult(stream);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class LeaseEventConsumeStream : IBrokerConsumeStream
    {
        private readonly Channel<ConsumeServerEvent> _events = Channel.CreateUnbounded<ConsumeServerEvent>();
        private readonly Channel<DeliverySettlementRequest> _settlements = Channel.CreateUnbounded<DeliverySettlementRequest>();

        public void PushEvent(ConsumeServerEvent evt) => _events.Writer.TryWrite(evt);

        public async Task<DeliverySettlementRequest> WaitSettlementAsync(TimeSpan timeout, CancellationToken ct) =>
            await _settlements.Reader.ReadAsync(ct).AsTask().WaitAsync(timeout, ct);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ConsumeServerEvent evt in _events.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return evt;
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            _settlements.Writer.TryWrite(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            _events.Writer.TryComplete();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            _events.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class BatchRecordingTransport : IBrokerGrpcTransport
    {
        public List<IReadOnlyList<OutgoingTransportMessage>> SendBatches { get; } = [];
        public List<IReadOnlyList<OutgoingTransportMessage>> PublishBatches { get; } = [];

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            SendBatches.Add(messages);
            return Task.CompletedTask;
        }

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            PublishBatches.Add(messages);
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

        public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotImplementedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotImplementedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class HeartbeatTestTransport(HeartbeatGate gate) : IBrokerGrpcTransport
    {
        public HeartbeatConsumeStream? Stream { get; private set; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotImplementedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            Stream = new HeartbeatConsumeStream(gate);
            return Task.FromResult<IBrokerConsumeStream>(Stream);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class HeartbeatConsumeStream(HeartbeatGate gate) : IBrokerConsumeStream
    {
        private readonly Channel<ReceivedClientDelivery> _deliveries = Channel.CreateUnbounded<ReceivedClientDelivery>();
        private readonly Channel<DeliverySettlementRequest> _settlements = Channel.CreateUnbounded<DeliverySettlementRequest>();

        public ConcurrentQueue<string> Heartbeats { get; } = new();

        public void Push(ReceivedClientDelivery delivery) => _deliveries.Writer.TryWrite(delivery);

        public async Task<DeliverySettlementRequest> WaitSettlementAsync(TimeSpan timeout, CancellationToken ct) =>
            await _settlements.Reader.ReadAsync(ct).AsTask().WaitAsync(timeout, ct);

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
            _settlements.Writer.TryWrite(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken)
        {
            Heartbeats.Enqueue(deliveryId);
            gate.ReleaseIfReady(Heartbeats.Count);
            return Task.CompletedTask;
        }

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
}
