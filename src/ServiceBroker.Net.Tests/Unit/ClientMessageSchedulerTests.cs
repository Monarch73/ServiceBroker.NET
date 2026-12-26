extern alias ClientAsm;

using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 3 message scheduling across <see cref="IMessageScheduler"/>, <see cref="IBus"/>,
/// <see cref="ConsumeContext"/>, <see cref="SendContext.ScheduledEnqueueTime"/>, TTL alignment, atomic consume-and-schedule,
/// and virtual-time <see cref="ITestHarness"/> observation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientMessageSchedulerTests
{
    private const string OrdersEndpoint = "orders";
    private const string TriggerEndpoint = "triggers";
    private const string FollowUpEndpoint = "follow-ups";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ScheduleSendAndPublish_ViaBusAndScopedScheduler_WaitForVirtualTimeAndObserveProbes()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
        {
            cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>());
            cfg.ReceiveEndpoint("audit", ep => ep.ConfigureConsumer<ScheduledOrderEventConsumer>());
        });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        DateTimeOffset sendDueUtc = clock.GetUtcNow().AddMinutes(5);
        TimeSpan publishDelay = TimeSpan.FromMinutes(10);
        DateTimeOffset publishDueUtc = clock.GetUtcNow().Add(publishDelay);

        ScheduledMessageHandle busSendHandle = await harness.Bus.ScheduleSendAsync(
            OrdersEndpoint,
            sendDueUtc,
            new ScheduledOrderCommand("cmd-bus"),
            cancellationToken: TestContext.CancellationToken);

        ScheduledMessageHandle scopedSendHandle;
        ScheduledMessageHandle busPublishHandle;
        ScheduledMessageHandle scopedPublishHandle;

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            IMessageScheduler scheduler = scope.ServiceProvider.GetRequiredService<IMessageScheduler>();
            scopedSendHandle = await scheduler.ScheduleSendAsync(
                OrdersEndpoint,
                TimeSpan.FromMinutes(3),
                new ScheduledOrderCommand("cmd-scoped"),
                cancellationToken: TestContext.CancellationToken);

            scopedPublishHandle = await scheduler.SchedulePublishAsync(
                publishDueUtc,
                new ScheduledOrderEvent("evt-scoped"),
                cancellationToken: TestContext.CancellationToken);
        }

        busPublishHandle = await harness.Bus.SchedulePublishAsync(
            publishDelay,
            new ScheduledOrderEvent("evt-bus"),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreNotEqual(Guid.Empty, busSendHandle.TokenId);
        Assert.AreNotEqual(Guid.Empty, scopedSendHandle.TokenId);
        Assert.AreNotEqual(Guid.Empty, busPublishHandle.TokenId);
        Assert.AreNotEqual(Guid.Empty, scopedPublishHandle.TokenId);
        Assert.AreEqual(4, harness.GetPendingScheduledMessageCount());
        Assert.AreEqual(4, harness.Scheduled.Count);
        Assert.AreEqual(0, harness.Sent.Count);
        Assert.AreEqual(0, harness.Published.Count);

        // Advance to 3 minutes: only scopedSendHandle fires.
        clock.Advance(TimeSpan.FromMinutes(3));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "cmd-scoped",
            TestContext.CancellationToken));
        Assert.AreEqual(3, harness.GetPendingScheduledMessageCount());

        // Advance to 5 minutes: busSendHandle fires.
        clock.Advance(TimeSpan.FromMinutes(2));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "cmd-bus",
            TestContext.CancellationToken));
        Assert.AreEqual(2, harness.GetPendingScheduledMessageCount());

        // Advance to 10 minutes: both published events fire.
        clock.Advance(TimeSpan.FromMinutes(5));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            m => m.OrderId == "evt-scoped",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            m => m.OrderId == "evt-bus",
            TestContext.CancellationToken));
        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
    }

    [TestMethod]
    public async Task ConfigureClearingScheduledEnqueueTime_DispatchesImmediatelyWithoutHeader()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
        {
            cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>());
            cfg.ReceiveEndpoint("audit", ep => ep.ConfigureConsumer<ScheduledOrderEventConsumer>());
        });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        DateTimeOffset futureUtc = clock.GetUtcNow().AddMinutes(10);

        ScheduledMessageHandle sendHandle = await harness.Bus.ScheduleSendAsync(
            OrdersEndpoint,
            futureUtc,
            new ScheduledOrderCommand("cleared-send"),
            configure: static ctx => ctx.ScheduledEnqueueTime = null,
            cancellationToken: TestContext.CancellationToken);

        ScheduledMessageHandle publishHandle = await harness.Bus.SchedulePublishAsync(
            futureUtc,
            new ScheduledOrderEvent("cleared-pub"),
            configure: static ctx => ctx.ScheduledEnqueueTime = null,
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
        Assert.AreEqual(0, harness.Scheduled.Count);
        Assert.AreEqual(clock.GetUtcNow(), sendHandle.ScheduledEnqueueTimeUtc);
        Assert.AreEqual(clock.GetUtcNow(), publishHandle.ScheduledEnqueueTimeUtc);

        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            static m => m.OrderId == "cleared-send",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            static m => m.OrderId == "cleared-pub",
            TestContext.CancellationToken));

        SentMessageRecord? sentRecord = await harness.Sent.FirstOrDefaultAsync(
            static r => r.Message is ScheduledOrderCommand { OrderId: "cleared-send" },
            TestContext.CancellationToken);
        PublishedMessageRecord? publishedRecord = await harness.Published.FirstOrDefaultAsync(
            static r => r.Message is ScheduledOrderEvent { OrderId: "cleared-pub" },
            TestContext.CancellationToken);

        Assert.IsNotNull(sentRecord?.Envelope);
        Assert.IsFalse(sentRecord.Envelope.Headers.ContainsKey(ServiceBrokerHeaders.ScheduledEnqueueTime));
        Assert.IsNotNull(publishedRecord?.Envelope);
        Assert.IsFalse(publishedRecord.Envelope.Headers.ContainsKey(ServiceBrokerHeaders.ScheduledEnqueueTime));
    }

    [TestMethod]
    public async Task CancelScheduledAsync_BeforeFirePreventsDelivery_DuplicateAndAfterFireReturnFalse()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
            cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>()));

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ScheduledMessageHandle cancelledHandle = await harness.Bus.ScheduleSendAsync(
            OrdersEndpoint,
            TimeSpan.FromMinutes(2),
            new ScheduledOrderCommand("cancel-me"),
            cancellationToken: TestContext.CancellationToken);

        ScheduledMessageHandle deliveredHandle = await harness.Bus.ScheduleSendAsync(
            OrdersEndpoint,
            TimeSpan.FromMinutes(2),
            new ScheduledOrderCommand("deliver-me"),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(2, harness.GetPendingScheduledMessageCount());
        Assert.IsFalse(await harness.Bus.CancelScheduledAsync(Guid.Empty, TestContext.CancellationToken));
        Assert.IsTrue(await harness.Bus.CancelScheduledAsync(cancelledHandle.TokenId, TestContext.CancellationToken));
        Assert.IsFalse(await harness.Bus.CancelScheduledAsync(cancelledHandle.TokenId, TestContext.CancellationToken));
        Assert.AreEqual(1, harness.GetPendingScheduledMessageCount());

        clock.Advance(TimeSpan.FromMinutes(2));

        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "deliver-me",
            TestContext.CancellationToken));
        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
        Assert.IsFalse(await harness.Bus.CancelScheduledAsync(deliveredHandle.TokenId, TestContext.CancellationToken));
        Assert.IsFalse(harness.Sent.Snapshot().Any(
            static r => r.Message is ScheduledOrderCommand { OrderId: "cancel-me" }));
    }

    [TestMethod]
    public async Task ScheduleWithPastOrZeroDelay_DispatchesImmediatelyAndCannotBeCancelled()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
        {
            cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>());
            cfg.ReceiveEndpoint("audit", ep => ep.ConfigureConsumer<ScheduledOrderEventConsumer>());
        });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ScheduledMessageHandle zeroSend = await harness.Bus.ScheduleSendAsync(
            OrdersEndpoint,
            TimeSpan.Zero,
            new ScheduledOrderCommand("zero-delay"),
            cancellationToken: TestContext.CancellationToken);

        ScheduledMessageHandle pastPublish = await harness.Bus.SchedulePublishAsync(
            clock.GetUtcNow().AddMinutes(-5),
            new ScheduledOrderEvent("past-event"),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "zero-delay",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            m => m.OrderId == "past-event",
            TestContext.CancellationToken));
        Assert.IsFalse(await harness.Bus.CancelScheduledAsync(zeroSend.TokenId, TestContext.CancellationToken));
        Assert.IsFalse(await harness.Bus.CancelScheduledAsync(pastPublish.TokenId, TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ScheduleBeyondMaxDelay_ThrowsArgumentOutOfRangeException()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, static _ => { });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        TimeSpan tooLargeDelay = ScheduleDelayPolicy.MaxScheduleDelay + TimeSpan.FromSeconds(1);
        DateTimeOffset tooFarUtc = clock.GetUtcNow().Add(tooLargeDelay);

        await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(() =>
            harness.Bus.ScheduleSendAsync(OrdersEndpoint, tooLargeDelay, new ScheduledOrderCommand("too-far"), cancellationToken: TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(() =>
            harness.Bus.ScheduleSendAsync(OrdersEndpoint, tooFarUtc, new ScheduledOrderCommand("too-far"), cancellationToken: TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(() =>
            harness.Bus.SchedulePublishAsync(tooLargeDelay, new ScheduledOrderEvent("too-far"), cancellationToken: TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(() =>
            harness.Bus.SchedulePublishAsync(tooFarUtc, new ScheduledOrderEvent("too-far"), cancellationToken: TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task SendContextScheduledEnqueueTime_RoutesSingleAndMixedBatchesTransparently()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
        {
            cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>());
            cfg.ReceiveEndpoint("audit", ep => ep.ConfigureConsumer<ScheduledOrderEventConsumer>());
        });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        DateTimeOffset futureUtc = clock.GetUtcNow().AddMinutes(4);
        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync(OrdersEndpoint, TestContext.CancellationToken);

        // Single Send with future ScheduledEnqueueTime
        await endpoint.SendAsync(
            new ScheduledOrderCommand("ctx-send"),
            ctx => ctx.ScheduledEnqueueTime = futureUtc,
            TestContext.CancellationToken);

        // Mixed SendBatch: one immediate, one scheduled
        await endpoint.SendBatchAsync(
            [new ScheduledOrderCommand("batch-now"), new ScheduledOrderCommand("batch-later")],
            ctx =>
            {
                if (ctx.Message.OrderId == "batch-later")
                {
                    ctx.ScheduledEnqueueTime = futureUtc;
                }
            },
            TestContext.CancellationToken);

        // Single Publish with future ScheduledEnqueueTime
        await harness.Bus.PublishAsync(
            new ScheduledOrderEvent("ctx-pub"),
            ctx => ctx.ScheduledEnqueueTime = futureUtc,
            TestContext.CancellationToken);

        // Mixed PublishBatch: one immediate, one scheduled
        await harness.Bus.PublishBatchAsync(
            [new ScheduledOrderEvent("pub-batch-now"), new ScheduledOrderEvent("pub-batch-later")],
            ctx =>
            {
                if (ctx.Message.OrderId == "pub-batch-later")
                {
                    ctx.ScheduledEnqueueTime = futureUtc;
                }
            },
            TestContext.CancellationToken);

        Assert.AreEqual(4, harness.GetPendingScheduledMessageCount());
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "batch-now",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            m => m.OrderId == "pub-batch-now",
            TestContext.CancellationToken));
        Assert.IsFalse(harness.Sent.Snapshot().Any(
            static r => r.Message is ScheduledOrderCommand { OrderId: "ctx-send" or "batch-later" }));

        clock.Advance(TimeSpan.FromMinutes(4));

        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "ctx-send",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "batch-later",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            m => m.OrderId == "ctx-pub",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            m => m.OrderId == "pub-batch-later",
            TestContext.CancellationToken));
        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
    }

    [TestMethod]
    public async Task ScheduledMessage_WithTimeToLive_AlignsExpiresAtToScheduledTimeAndSetsHeader()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
            cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>()));

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        DateTimeOffset scheduledUtc = clock.GetUtcNow().AddMinutes(10);
        TimeSpan ttl = TimeSpan.FromMinutes(2);

        await harness.Bus.ScheduleSendAsync(
            OrdersEndpoint,
            scheduledUtc,
            new ScheduledOrderCommand("ttl-order"),
            ctx => ctx.TimeToLive = ttl,
            TestContext.CancellationToken);

        ScheduledMessageRecord? record = await harness.Scheduled.FirstOrDefaultAsync(
            static r => r.Message is ScheduledOrderCommand { OrderId: "ttl-order" },
            TestContext.CancellationToken);
        Assert.IsNotNull(record);
        Assert.IsNotNull(record.Envelope);
        Assert.AreEqual(scheduledUtc.Add(ttl), record.Envelope.ExpiresAt);
        Assert.AreEqual(
            scheduledUtc.ToString("O", CultureInfo.InvariantCulture),
            record.Envelope.Headers[ServiceBrokerHeaders.ScheduledEnqueueTime]);

        // Wait until scheduled delivery time (past now + ttl): message must still be consumed, NOT expired!
        clock.Advance(TimeSpan.FromMinutes(10));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "ttl-order",
            TestContext.CancellationToken));
        Assert.AreEqual(0, harness.DeadLettered.Count);
    }

    [TestMethod]
    public async Task ConsumerSchedule_CommitsAtomicallyWithCorrelation_DiscardsOnThrow_AndSupportsLocalAndCrossTxCancel()
    {
        var clock = new ManualTimeProvider();
        var state = new ConsumerScheduleState();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
        {
            cfg.ReceiveEndpoint(TriggerEndpoint, ep => ep.ConfigureConsumer<TriggerSchedulingConsumer>());
            cfg.ReceiveEndpoint(FollowUpEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>());
        }, services => services.AddSingleton(state));

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        // 1. Pre-schedule a cross-transaction token to be cancelled from inside the consumer.
        ScheduledMessageHandle existingHandle = await harness.Bus.ScheduleSendAsync(
            FollowUpEndpoint,
            TimeSpan.FromMinutes(30),
            new ScheduledOrderCommand("cross-tx-target"),
            cancellationToken: TestContext.CancellationToken);
        state.CrossTxTokenToCancel = existingHandle.TokenId;

        Guid rootCorrelationId = Guid.CreateVersion7();
        Guid triggerMessageId = Guid.CreateVersion7();

        // 2. Success trigger: schedules follow-up + schedules & locally cancels same-attempt + cancels cross-tx token.
        ISendEndpoint triggerEndpoint = await harness.Bus.GetSendEndpointAsync(TriggerEndpoint, TestContext.CancellationToken);
        await triggerEndpoint.SendAsync(
            new TriggerCommand("ok", ShouldThrow: false),
            ctx =>
            {
                ctx.MessageId = triggerMessageId;
                ctx.CorrelationId = rootCorrelationId;
            },
            TestContext.CancellationToken);

        Assert.IsTrue(await harness.Consumed.AnyAsync<TriggerCommand>(
            m => m.Id == "ok",
            TestContext.CancellationToken));
        Assert.IsTrue(state.LocalCancelResult);
        Assert.IsTrue(state.CrossTxCancelResult);

        // Wait for DeliveryAck to flush the buffered follow-up schedule before asserting pending count.
        ScheduledMessageRecord? followUp = await harness.Scheduled.FirstOrDefaultAsync(
            static r => r.Message is ScheduledOrderCommand { OrderId: "committed-ok" },
            TestContext.CancellationToken);
        Assert.IsNotNull(followUp);
        // Only the committed follow-up remains pending.
        Assert.AreEqual(1, harness.GetPendingScheduledMessageCount());
        Assert.IsTrue(followUp.FromConsumerAck);
        Assert.AreEqual(rootCorrelationId, followUp.Envelope?.CorrelationId);
        Assert.AreEqual(triggerMessageId, followUp.Envelope?.CausationId);

        // 3. Throwing trigger: buffered schedule must be discarded atomically.
        await triggerEndpoint.SendAsync(
            new TriggerCommand("boom", ShouldThrow: true),
            TestContext.CancellationToken);

        Assert.IsTrue(await harness.Faulted.AnyAsync<TriggerCommand>(
            m => m.Id == "boom",
            TestContext.CancellationToken));
        Assert.AreEqual(1, harness.GetPendingScheduledMessageCount());

        // Advance time: only "committed-ok" is delivered.
        clock.Advance(TimeSpan.FromMinutes(30));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            m => m.OrderId == "committed-ok",
            TestContext.CancellationToken));
        Assert.IsFalse(harness.Sent.Snapshot().Any(
            static r => r.Message is ScheduledOrderCommand { OrderId: "same-attempt-cancelled" or "discarded-boom" or "cross-tx-target" }));
    }

    [TestMethod]
    public async Task FilterShortCircuit_OnScheduleSendAndPublish_ThrowsInvalidOperationException()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
        {
            cfg.AddSendFilter<ShortCircuitSendFilter>();
            cfg.AddPublishFilter<ShortCircuitPublishFilter>();
        });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            harness.Bus.ScheduleSendAsync(
                OrdersEndpoint,
                TimeSpan.FromMinutes(1),
                new ScheduledOrderCommand("blocked"),
                cancellationToken: TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            harness.Bus.SchedulePublishAsync(
                TimeSpan.FromMinutes(1),
                new ScheduledOrderEvent("blocked"),
                cancellationToken: TestContext.CancellationToken));

        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
    }

    [TestMethod]
    public async Task ConsumerTransparentScheduledEnqueueTime_AndScopedSchedulerInsideConsumer_BufferAtomically()
    {
        var clock = new ManualTimeProvider();
        await using ServiceProvider provider = BuildHarnessProvider(clock, cfg =>
        {
            cfg.ReceiveEndpoint(TriggerEndpoint, ep => ep.ConfigureConsumer<TransparentSchedulingConsumer>());
            cfg.ReceiveEndpoint(FollowUpEndpoint, ep => ep.ConfigureConsumer<ScheduledOrderCommandConsumer>());
            cfg.ReceiveEndpoint("audit", ep => ep.ConfigureConsumer<ScheduledOrderEventConsumer>());
        });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        DateTimeOffset dueUtc = clock.GetUtcNow().AddMinutes(7);
        ISendEndpoint triggerEndpoint = await harness.Bus.GetSendEndpointAsync(TriggerEndpoint, TestContext.CancellationToken);
        await triggerEndpoint.SendAsync(new TransparentScheduleTrigger(dueUtc), TestContext.CancellationToken);

        Assert.IsTrue(await harness.Consumed.AnyAsync<TransparentScheduleTrigger>(
            predicate: null,
            TestContext.CancellationToken));
        Assert.IsNotNull(await harness.Scheduled.FirstOrDefaultAsync(
            static r => r.Message is ScheduledOrderCommand { OrderId: "scoped-in-consumer" },
            TestContext.CancellationToken));
        Assert.AreEqual(3, harness.GetPendingScheduledMessageCount());
        Assert.AreEqual(0, harness.Sent.Snapshot().Count(static r => r.EndpointName == FollowUpEndpoint));
        Assert.AreEqual(0, harness.Published.Count);

        clock.Advance(TimeSpan.FromMinutes(7));

        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            static m => m.OrderId == "buf-send",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderCommand>(
            static m => m.OrderId == "scoped-in-consumer",
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<ScheduledOrderEvent>(
            static m => m.OrderId == "buf-pub",
            TestContext.CancellationToken));
        Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());
    }

    [TestMethod]
    public void AtomicOutgoingBuffer_AndGrpcProtoMapper_HandleScheduledMessagesAccurately()
    {
        var buffer = new AtomicOutgoingBuffer(100);
        var tokenId = Guid.CreateVersion7();
        DateTimeOffset dueUtc = new(2026, 6, 15, 12, 30, 0, TimeSpan.Zero);
        var outgoing = new OutgoingTransportMessage(OrdersEndpoint, "pk-1", ["urn:message:test:cmd:v1"], new byte[40]);
        var scheduled = new ScheduledTransportMessage(tokenId, ScheduledTransportOperationKind.Send, outgoing, dueUtc);

        buffer.AddScheduled(scheduled);
        Assert.AreEqual(40L, buffer.TotalBufferedBytes);
        Assert.HasCount(1, buffer.SnapshotSchedules());

        Assert.ThrowsExactly<MessageTooLargeException>(() =>
            buffer.AddScheduled(scheduled with { TokenId = Guid.CreateVersion7(), Message = outgoing with { EnvelopeJsonUtf8 = new byte[61] } }));
        Assert.AreEqual(40L, buffer.TotalBufferedBytes);

        DeliverySettlementRequest ack = buffer.CreateAckSettlement("del-sched-1");
        Assert.IsNotNull(ack.DownstreamSchedules);
        Assert.HasCount(1, ack.DownstreamSchedules);

        ClientAsm::ServiceBroker.Net.Protocol.V1.ConsumeClientFrame frame = GrpcProtoMapper.ToSettlementFrame(ack, "host-1");
        Assert.HasCount(1, frame.Ack.DownstreamSchedules);
        Assert.AreEqual(tokenId.ToString("D"), frame.Ack.DownstreamSchedules[0].TokenId);
        Assert.AreEqual(ClientAsm::ServiceBroker.Net.Protocol.V1.ScheduledOperationKind.Send, frame.Ack.DownstreamSchedules[0].OperationKind);
        Assert.AreEqual(dueUtc.ToUnixTimeMilliseconds(), frame.Ack.DownstreamSchedules[0].ScheduledEnqueueUnixMs);

        Assert.IsFalse(buffer.TryRemoveScheduled(Guid.NewGuid()));
        Assert.IsTrue(buffer.TryRemoveScheduled(tokenId));
        Assert.AreEqual(0L, buffer.TotalBufferedBytes);
        Assert.IsEmpty(buffer.SnapshotSchedules());
    }

    private static ServiceProvider BuildHarnessProvider(
        ManualTimeProvider clock,
        Action<IServiceBrokerClientConfigurator> configure,
        Action<IServiceCollection>? configureServices = null)
    {
        var services = new ServiceCollection();
        configureServices?.Invoke(services);
        services.AddServiceBrokerTestHarness(
            configure,
            harness => harness.TimeProvider = clock);

        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    [MessageType("urn:message:wave3-sched:order-cmd:v1")]
    private sealed record ScheduledOrderCommand(string OrderId);

    [MessageType("urn:message:wave3-sched:order-evt:v1")]
    private sealed record ScheduledOrderEvent(string OrderId);

    [MessageType("urn:message:wave3-sched:trigger:v1")]
    private sealed record TriggerCommand(string Id, bool ShouldThrow);

    [MessageType("urn:message:wave3-sched:transparent-trigger:v1")]
    private sealed record TransparentScheduleTrigger(DateTimeOffset DueUtc);

    private sealed class ConsumerScheduleState
    {
        public Guid CrossTxTokenToCancel { get; set; }
        public bool LocalCancelResult { get; set; }
        public bool CrossTxCancelResult { get; set; }
    }

    private sealed class ScheduledOrderCommandConsumer : IConsumer<ScheduledOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<ScheduledOrderCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ScheduledOrderEventConsumer : IConsumer<ScheduledOrderEvent>
    {
        public Task ConsumeAsync(ConsumeContext<ScheduledOrderEvent> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class TriggerSchedulingConsumer(ConsumerScheduleState state) : IConsumer<TriggerCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerCommand> context, CancellationToken cancellationToken = default)
        {
            if (context.Message.ShouldThrow)
            {
                await context.ScheduleSendAsync(
                    FollowUpEndpoint,
                    TimeSpan.FromMinutes(5),
                    new ScheduledOrderCommand("discarded-boom"),
                    cancellationToken: cancellationToken);
                throw new InvalidOperationException("Simulated consumer failure.");
            }

            await context.ScheduleSendAsync(
                FollowUpEndpoint,
                TimeSpan.FromMinutes(5),
                new ScheduledOrderCommand("committed-ok"),
                cancellationToken: cancellationToken);

            ScheduledMessageHandle tempHandle = await context.ScheduleSendAsync(
                FollowUpEndpoint,
                TimeSpan.FromMinutes(5),
                new ScheduledOrderCommand("same-attempt-cancelled"),
                cancellationToken: cancellationToken);

            state.LocalCancelResult = await context.CancelScheduledAsync(tempHandle.TokenId, cancellationToken);
            state.CrossTxCancelResult = await context.CancelScheduledAsync(state.CrossTxTokenToCancel, cancellationToken);
        }
    }

    private sealed class ShortCircuitSendFilter : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ShortCircuitPublishFilter : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class TransparentSchedulingConsumer(IMessageScheduler scheduler) : IConsumer<TransparentScheduleTrigger>
    {
        public async Task ConsumeAsync(ConsumeContext<TransparentScheduleTrigger> context, CancellationToken cancellationToken = default)
        {
            DateTimeOffset dueUtc = context.Message.DueUtc;
            ISendEndpoint followUp = await context.GetSendEndpointAsync(FollowUpEndpoint, cancellationToken);
            await followUp.SendAsync(
                new ScheduledOrderCommand("buf-send"),
                ctx => ctx.ScheduledEnqueueTime = dueUtc,
                cancellationToken);

            await context.PublishAsync(
                new ScheduledOrderEvent("buf-pub"),
                ctx => ctx.ScheduledEnqueueTime = dueUtc,
                cancellationToken);

            await scheduler.ScheduleSendAsync(
                FollowUpEndpoint,
                dueUtc,
                new ScheduledOrderCommand("scoped-in-consumer"),
                cancellationToken: cancellationToken);
        }
    }
}
