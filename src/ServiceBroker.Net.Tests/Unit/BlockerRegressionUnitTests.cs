using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Regression unit tests for Blockers #4, #5, and #6:
/// - <see cref="TestBenchSqlInspector.SeedCorruptRawBytesAsync"/> safety guardrail
/// - <see cref="ServiceBrokerClientHostedService"/> non-blocking startup on broker outage &amp; partial failure cleanup
/// - <see cref="ServiceBrokerClientHostedService"/> late-delivery drain and safe stream disposal during <c>StopAsync</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BlockerRegressionUnitTests
{
    private static readonly string[] ExpectedDeliveryIds = ["del-1", "del-2"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task SeedCorruptRawBytesAsyncEnforcesTestBenchSafetyGuardBeforeOpeningSql()
    {
        var inspector = new TestBenchSqlInspector(Options.Create(new TestBenchOptions
        {
            SqlConnectionString = "Server=prod-sql.internal;Database=OrdersProduction;User Id=sa;Password=ProdPassword!1;",
            AllowedTestDatabasePrefix = "sb_test_",
            AllowDestructiveOperations = false,
        }));

        TestBenchSafetyException ex = await Assert.ThrowsExactlyAsync<TestBenchSafetyException>(
            () => inspector.SeedCorruptRawBytesAsync("orders", "<<<corrupt>>>", TestContext.CancellationToken));

        Assert.Contains("OrdersProduction", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ProdPassword!1", ex.Message, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task ClientStartAsyncDoesNotFailOnBrokerOutageAndRecoversViaReconnect()
    {
        var transport = new OutageAtStartupFakeTransport();
        var delivered = new ConcurrentQueue<string>();

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(delivered);
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "blocker5-outage-client";
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(15);
                opt.ReconnectMaxDelay = TimeSpan.FromMilliseconds(40);
            });
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<CaptureOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        ServiceBrokerClientHostedService hosted = provider
            .GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();
        IEndpointStreamStateProvider stateProvider = provider.GetRequiredService<IEndpointStreamStateProvider>();

        // Broker unreachable on initial StartAsync -> must NOT throw, must enter Reconnecting
        await hosted.StartAsync(TestContext.CancellationToken);
        try
        {
            Assert.AreEqual(EndpointStreamState.Reconnecting, stateProvider.GetEndpointState("orders"));

            // Allow broker to recover -> background supervisor must transition to Connected automatically
            transport.AllowConnect();
            await transport.ConnectedSignal.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

            var deadline = DateTimeOffset.UtcNow.AddSeconds(2);
            while (stateProvider.GetEndpointState("orders") != EndpointStreamState.Connected && DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(10, TestContext.CancellationToken);
            }

            Assert.AreEqual(EndpointStreamState.Connected, stateProvider.GetEndpointState("orders"));
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }

        Assert.AreEqual(EndpointStreamState.Stopped, stateProvider.GetEndpointState("orders"));
    }

    [TestMethod]
    public async Task ClientStartAsyncCleansUpEarlierSessionsWhenLaterEndpointFailsConfiguration()
    {
        var transport = new PartialStartupFailureTransport();

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "blocker5-partial-fail");
            cfg.ReceiveEndpoint("ep-one", ep => ep.ConfigureConsumer<NoOpOrderConsumer>());
            cfg.ReceiveEndpoint("ep-two", ep => ep.ConfigureConsumer<NoOpOrderConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        ServiceBrokerClientHostedService hosted = provider
            .GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();
        IEndpointStreamStateProvider stateProvider = provider.GetRequiredService<IEndpointStreamStateProvider>();

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => hosted.StartAsync(TestContext.CancellationToken));

        Assert.IsNotNull(transport.FirstStream);
        Assert.IsTrue(transport.FirstStream.IsDisposed, "First opened stream must be disposed if a later endpoint fails startup.");
        Assert.AreEqual(EndpointStreamState.Stopped, stateProvider.GetEndpointState("ep-one"));
        Assert.AreEqual(EndpointStreamState.Stopped, stateProvider.GetEndpointState("ep-two"));
        Assert.AreEqual(0, stateProvider.GetEndpointStates().Count);
    }

    [TestMethod]
    public async Task ClientStopAsyncDrainsLateArrivingDeliveriesAndDisposesStreamsOnlyAfterAllInFlightComplete()
    {
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSecond = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var gate = new TwoStageConsumerGate(firstStarted, releaseFirst, secondStarted, releaseSecond);
        var transport = new DrainRaceFakeTransport();

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(gate);
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "blocker6-drain-client";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(5);
            });
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<TwoStageOrderConsumer>();
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        ServiceBrokerClientHostedService hosted = provider
            .GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        DrainRaceConsumeStream stream = transport.Stream!;

        ReadOnlyMemory<byte> payload1 = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new TestOrder("ORD-1"), registry, "app"));
        ReadOnlyMemory<byte> payload2 = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new TestOrder("ORD-2"), registry, "app"));

        // Push delivery 1 and wait until consumer is running
        stream.PushDelivery(new ReceivedClientDelivery(
            "del-1",
            payload1,
            new ServiceBrokerReceiveInfo("del-1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            false));
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Start StopAsync while delivery 1 is in flight
        Task stopTask = hosted.StopAsync(TestContext.CancellationToken);
        await stream.DrainSent.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Simulate late delivery 2 arriving on the gRPC stream AFTER DrainRequest was sent (before server processed Drain)
        stream.PushDelivery(new ReceivedClientDelivery(
            "del-2",
            payload2,
            new ServiceBrokerReceiveInfo("del-2", Guid.NewGuid(), Guid.NewGuid(), 2, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            false));
        await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Release delivery 1: StopAsync must STILL wait for late delivery 2 and must NOT have completed/disposed the stream yet
        releaseFirst.TrySetResult();
        await Task.Delay(TimeSpan.FromMilliseconds(50), TestContext.CancellationToken);
        Assert.IsFalse(stream.RequestsCompleted, "Stream must not complete requests while late delivery 2 is still in flight.");
        Assert.IsFalse(stream.IsDisposed, "Stream must not be disposed while late delivery 2 is still in flight.");

        // Release delivery 2 -> StopAsync must drain, ACK both deliveries, complete requests, and then dispose
        releaseSecond.TrySetResult();
        await stopTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        Assert.IsTrue(stream.RequestsCompleted);
        Assert.IsTrue(stream.IsDisposed);
        Assert.AreEqual(2, stream.Settlements.Count);
        Assert.IsTrue(stream.Settlements.All(static s => s.IsAck));
        CollectionAssert.AreEquivalent(ExpectedDeliveryIds, stream.Settlements.Select(static s => s.DeliveryId).ToArray());
        IEndpointStreamStateProvider stateProvider = provider.GetRequiredService<IEndpointStreamStateProvider>();
        Assert.AreEqual(0, stateProvider.GetEndpointStates().Count);
        Assert.IsFalse(stream.HadWriteAfterDispose);
    }

    [MessageType("urn:message:blocker:test-order:v1")]
    private sealed record TestOrder(string OrderId);

    private sealed class CaptureOrderConsumer(ConcurrentQueue<string> delivered) : IConsumer<TestOrder>
    {
        public Task ConsumeAsync(ConsumeContext<TestOrder> context, CancellationToken cancellationToken = default)
        {
            delivered.Enqueue(context.Message.OrderId);
            return Task.CompletedTask;
        }
    }

    private sealed class NoOpOrderConsumer : IConsumer<TestOrder>
    {
        public Task ConsumeAsync(ConsumeContext<TestOrder> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class TwoStageConsumerGate(
        TaskCompletionSource firstStarted,
        TaskCompletionSource releaseFirst,
        TaskCompletionSource secondStarted,
        TaskCompletionSource releaseSecond)
    {
        public TaskCompletionSource FirstStarted { get; } = firstStarted;
        public TaskCompletionSource ReleaseFirst { get; } = releaseFirst;
        public TaskCompletionSource SecondStarted { get; } = secondStarted;
        public TaskCompletionSource ReleaseSecond { get; } = releaseSecond;
    }

    private sealed class TwoStageOrderConsumer(TwoStageConsumerGate gate) : IConsumer<TestOrder>
    {
        public async Task ConsumeAsync(ConsumeContext<TestOrder> context, CancellationToken cancellationToken = default)
        {
            if (context.Message.OrderId == "ORD-1")
            {
                gate.FirstStarted.TrySetResult();
                await gate.ReleaseFirst.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                gate.SecondStarted.TrySetResult();
                await gate.ReleaseSecond.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private sealed class OutageAtStartupFakeTransport : IBrokerGrpcTransport
    {
        private readonly TaskCompletionSource _connectedSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _canConnect;

        public Task ConnectedSignal => _connectedSignal.Task;

        public void AllowConnect() => Volatile.Write(ref _canConnect, 1);

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref _canConnect) == 0)
            {
                throw new BrokerUnavailableException("Simulated broker unavailable at startup.");
            }

            return Task.CompletedTask;
        }

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            if (Volatile.Read(ref _canConnect) == 0)
            {
                throw new BrokerUnavailableException("Simulated broker unavailable at startup.");
            }

            _connectedSignal.TrySetResult();
            return Task.FromResult<IBrokerConsumeStream>(new DrainRaceConsumeStream());
        }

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
            throw new NotImplementedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class PartialStartupFailureTransport : IBrokerGrpcTransport
    {
        public DrainRaceConsumeStream? FirstStream { get; private set; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
        {
            if (endpoint.EndpointName == "ep-two")
            {
                throw new ServiceBrokerConfigurationException("Invalid endpoint configuration for ep-two.");
            }

            return Task.CompletedTask;
        }

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            var stream = new DrainRaceConsumeStream();
            FirstStream ??= stream;
            return Task.FromResult<IBrokerConsumeStream>(stream);
        }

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
            throw new NotImplementedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DrainRaceFakeTransport : IBrokerGrpcTransport
    {
        public DrainRaceConsumeStream? Stream { get; private set; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            Stream = new DrainRaceConsumeStream();
            return Task.FromResult<IBrokerConsumeStream>(Stream);
        }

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
            throw new NotImplementedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DrainRaceConsumeStream : IBrokerConsumeStream
    {
        private readonly Channel<ReceivedClientDelivery> _deliveries = Channel.CreateUnbounded<ReceivedClientDelivery>();
        private readonly TaskCompletionSource _drainSent = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _requestsCompleted;
        private int _disposed;

        public Task DrainSent => _drainSent.Task;
        public bool RequestsCompleted => Volatile.Read(ref _requestsCompleted) != 0;
        public bool IsDisposed => Volatile.Read(ref _disposed) != 0;
        public bool HadWriteAfterDispose { get; private set; }
        public ConcurrentQueue<DeliverySettlementRequest> Settlements { get; } = new();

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
            if (IsDisposed)
            {
                HadWriteAfterDispose = true;
                throw new ObjectDisposedException(nameof(DrainRaceConsumeStream));
            }

            Settlements.Enqueue(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken)
        {
            if (IsDisposed)
            {
                HadWriteAfterDispose = true;
                throw new ObjectDisposedException(nameof(DrainRaceConsumeStream));
            }

            return Task.CompletedTask;
        }

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken)
        {
            _drainSent.TrySetResult();
            return Task.CompletedTask;
        }

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            Interlocked.Exchange(ref _requestsCompleted, 1);
            _deliveries.Writer.TryComplete();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            Interlocked.Exchange(ref _disposed, 1);
            _deliveries.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }
}
