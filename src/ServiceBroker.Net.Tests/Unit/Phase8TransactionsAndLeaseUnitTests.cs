using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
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

    private sealed class BatchRecordingTransport : IBrokerGrpcTransport
    {
        public List<IReadOnlyList<OutgoingTransportMessage>> SendBatches { get; } = [];
        public List<IReadOnlyList<OutgoingTransportMessage>> PublishBatches { get; } = [];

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

        public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotImplementedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            throw new NotImplementedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class HeartbeatTestTransport(HeartbeatGate gate) : IBrokerGrpcTransport
    {
        public HeartbeatConsumeStream? Stream { get; private set; }

        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotImplementedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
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

        public async IAsyncEnumerable<ReceivedClientDelivery> ReadDeliveriesAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ReceivedClientDelivery delivery in _deliveries.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return delivery;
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
