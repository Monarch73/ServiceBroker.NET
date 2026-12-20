using System.Collections.Concurrent;
using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;
using ServiceBroker.Net.Testing.Transport;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class InMemoryTestHarnessUnitTests
{
    private static readonly string[] ExpectedKeyAOrder = ["A1", "A2"];

    public TestContext TestContext { get; set; } = null!;

    // Scenario 1: Send & SendBatch + PartitionKey strict FIFO ordering (plus concurrent different-key dispatch)
    [TestMethod]
    public async Task SendAndSendBatch_WithPartitionKey_EnforcesStrictFifoPerKeyAndConcurrentDifferentKeys()
    {
        var gate = new PartitionOrderingGate();
        var services = new ServiceCollection();
        services.AddSingleton(gate);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<PartitionedOrderConsumer>();
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        await endpoint.SendAsync(new PartitionedCommand("A1", "key-a"), ctx => ctx.PartitionKey = "key-a", TestContext.CancellationToken);
        await endpoint.SendBatchAsync(
            [
                new PartitionedCommand("A2", "key-a"),
                new PartitionedCommand("B1", "key-b"),
            ],
            ctx => ctx.PartitionKey = ctx.Message.PartitionKey,
            TestContext.CancellationToken);

        try
        {
            // Both A1 and B1 must dispatch concurrently while A2 waits behind A1.
            await gate.A1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            await gate.B1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.IsFalse(gate.A2Entered.Task.IsCompleted, "Message A2 with same PartitionKey must wait until A1 settles.");
            Assert.AreEqual(1, harness.GetPendingDeliveryCount("orders"));
        }
        finally
        {
            gate.ReleaseA1.TrySetResult();
        }

        await gate.A2Entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        IReadOnlyList<SentMessageRecord> sent = await harness.Sent.SelectAsync(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> consumed = await harness.Consumed.SelectAsync(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(3, sent);
        Assert.IsFalse(sent.Single(static r => ((PartitionedCommand)r.Message!).Id == "A1").IsBatch);
        Assert.IsTrue(sent.Single(static r => ((PartitionedCommand)r.Message!).Id == "A2").IsBatch);
        Assert.IsTrue(sent.Single(static r => ((PartitionedCommand)r.Message!).Id == "B1").IsBatch);

        string[] keyAOrder = consumed
            .Select(static r => (PartitionedCommand)r.Message!)
            .Where(static m => m.PartitionKey == "key-a")
            .Select(static m => m.Id)
            .ToArray();
        CollectionAssert.AreEqual(ExpectedKeyAOrder, keyAOrder);
    }

    // Scenario 2: Publish & PublishBatch + polymorphic interface/base URN fan-out & exact subscriber counts
    [TestMethod]
    public async Task PublishAndPublishBatch_WithPolymorphicHierarchy_FansOutWithExactSubscriberCounts()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddMessageType<OrderCreatedEvent>();
                cfg.ReceiveEndpoint("audit", ep => ep.ConfigureConsumer<OrderEventInterfaceConsumer>());
                cfg.ReceiveEndpoint("billing", ep => ep.ConfigureConsumer<OrderEventBaseConsumer>());
                cfg.ReceiveEndpoint("shipping", ep => ep.ConfigureConsumer<OrderEventConcreteConsumer>());
            },
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new OrderCreatedEvent("o-1", 10m), TestContext.CancellationToken);
        await harness.Bus.PublishBatchAsync(
            [
                new OrderCreatedEvent("o-2", 20m),
                new OrderCreatedEvent("o-3", 30m),
            ],
            cancellationToken: TestContext.CancellationToken);

        IReadOnlyList<PublishedMessageRecord> published = await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> consumed = await harness.Consumed.SelectAsync(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(3, published);
        Assert.IsTrue(published.All(static p => p.SubscriberCount == 3));
        Assert.HasCount(9, consumed);
        Assert.IsTrue(await harness.GetConsumerHarness<OrderEventInterfaceConsumer>().Consumed.AnyAsync<OrderCreatedEvent>(e => e.OrderId == "o-2", TestContext.CancellationToken));
        Assert.IsTrue(await harness.GetConsumerHarness<OrderEventBaseConsumer>().Consumed.AnyAsync<OrderCreatedEvent>(e => e.OrderId == "o-3", TestContext.CancellationToken));
        Assert.IsTrue(await harness.GetConsumerHarness<OrderEventConcreteConsumer>().Consumed.AnyAsync<OrderCreatedEvent>(e => e.OrderId == "o-1", TestContext.CancellationToken));
    }

    // Scenario 3: Request/Response (single reply, discriminated dual Response<T1, T2>, RequestFaultException, RequestTimeoutException via ManualTimeProvider)
    [TestMethod]
    public async Task RequestResponse_CoversSingleDualFaultAndVirtualTimeTimeout()
    {
        var manualTime = new ManualTimeProvider();
        var slowGate = new SlowLookupGate();
        var services = new ServiceCollection();
        services.AddSingleton(slowGate);
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.ReceiveEndpoint("lookup", ep => ep.ConfigureConsumer<OrderLookupConsumer>());
                cfg.ReceiveEndpoint("slow", ep => ep.ConfigureConsumer<SlowLookupConsumer>());
            },
            h => h.TimeProvider = manualTime);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        IRequestClient<LookupOrder> client = harness.CreateRequestClient<LookupOrder>("lookup", TimeSpan.FromSeconds(10));

        Response<OrderFound> single = await client.GetResponseAsync<OrderFound>(new LookupOrder("found"), TestContext.CancellationToken);
        Assert.AreEqual("found", single.Message.OrderId);

        Response<OrderFound, OrderNotFound> foundDual = await client.GetResponseAsync<OrderFound, OrderNotFound>(
            new LookupOrder("found"),
            TestContext.CancellationToken);
        Assert.IsTrue(foundDual.Is<OrderFound>(out Response<OrderFound>? first));
        Assert.AreEqual("found", first!.Message.OrderId);

        Response<OrderFound, OrderNotFound> notFoundDual = await client.GetResponseAsync<OrderFound, OrderNotFound>(
            new LookupOrder("missing"),
            TestContext.CancellationToken);
        Assert.IsTrue(notFoundDual.Is<OrderNotFound>(out Response<OrderNotFound>? second));
        Assert.AreEqual("missing", second!.Message.OrderId);

        RequestFaultException faultEx = await Assert.ThrowsExactlyAsync<RequestFaultException>(
            () => client.GetResponseAsync<OrderFound>(new LookupOrder("boom"), TestContext.CancellationToken));
        StringAssert.Contains(faultEx.RemoteMessage, "Lookup failed");

        IRequestClient<LookupOrder> slowClient = harness.CreateRequestClient<LookupOrder>("slow", TimeSpan.FromSeconds(30));
        Task<Response<OrderFound>> pendingRequest = slowClient.GetResponseAsync<OrderFound>(new LookupOrder("hang"), TestContext.CancellationToken);
        try
        {
            Assert.IsTrue(await harness.Sent.AnyAsync(r => r.IsRequest && r.EndpointName == "slow", TestContext.CancellationToken));
            Assert.IsFalse(pendingRequest.IsCompleted);

            await manualTime.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(30), cancellationToken: TestContext.CancellationToken);
            manualTime.Advance(TimeSpan.FromSeconds(30));
            await Assert.ThrowsExactlyAsync<RequestTimeoutException>(() => pendingRequest);
        }
        finally
        {
            slowGate.Release.TrySetResult();
        }
    }

    // Scenario 4: Atomic consume-and-forward (FR-047) commit on ACK and discard on consumer exception/retry
    [TestMethod]
    public async Task AtomicConsumeAndForward_DiscardsOnFailedAttemptAndCommitsOnAck()
    {
        var tracker = new FlakyForwardState();
        var services = new ServiceCollection();
        services.AddSingleton(tracker);
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.ReceiveEndpoint("ingest", ep =>
                {
                    ep.ConfigureConsumer<ForwardingOrderConsumer>();
                    ep.UseImmediateRetry(r => r.Immediate(1));
                });
                cfg.ReceiveEndpoint("downstream", ep => ep.ConfigureConsumer<DownstreamCommandConsumer>());
                cfg.ReceiveEndpoint("events", ep => ep.ConfigureConsumer<OrderEventConcreteConsumer>());
            },
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint ingest = await harness.Bus.GetSendEndpointAsync("ingest", TestContext.CancellationToken);
        await ingest.SendAsync(new ForwardCommand("fwd-1"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.Consumed.AnyAsync<DownstreamCommand>(m => m.Id == "fwd-1", TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<OrderCreatedEvent>(e => e.OrderId == "fwd-1", TestContext.CancellationToken));

        IReadOnlyList<SentMessageRecord> downstreamSends = await harness.Sent.SelectAsync(
            r => r.EndpointName == "downstream",
            TestContext.CancellationToken);
        IReadOnlyList<PublishedMessageRecord> forwardedPublishes = await harness.Published.SelectAsync(
            r => r.Message is OrderCreatedEvent,
            TestContext.CancellationToken);

        // First attempt threw after buffering downstream send + publish; only the winning ACK committed.
        Assert.AreEqual(2, tracker.Attempts);
        Assert.HasCount(1, downstreamSends);
        Assert.IsTrue(downstreamSends[0].FromConsumerAck);
        Assert.HasCount(1, forwardedPublishes);
        Assert.IsTrue(forwardedPublishes[0].FromConsumerAck);
    }

    // Scenario 5: Tier 1 immediate retry (fault recorded on failed attempt, consumed recorded on retry success) + Handle<T>/Ignore<T>
    [TestMethod]
    public async Task ImmediateRetry_RecordsFaultThenSuccessAndHonorsHandleAndIgnoreRules()
    {
        var state = new ImmediateRetryState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("retry-ep", ep =>
            {
                ep.ConfigureConsumer<ImmediateRetryConsumer>();
                ep.UseImmediateRetry(r => r
                    .Immediate(2)
                    .Handle<TransientTestException>()
                    .Ignore<FatalTestException>());
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("retry-ep", TestContext.CancellationToken);

        // Transient failure succeeds on attempt index 1 (second try)
        await endpoint.SendAsync(new RetryTestCommand("ok-on-retry", "transient"), TestContext.CancellationToken);
        Assert.IsTrue(await harness.Consumed.AnyAsync(r => r.Message is RetryTestCommand { Id: "ok-on-retry" } && r.RetryAttempt == 1, TestContext.CancellationToken));
        IReadOnlyList<FaultedMessageRecord> transientFaults = await harness.Faulted.SelectAsync(
            r => r.Message is RetryTestCommand { Id: "ok-on-retry" },
            TestContext.CancellationToken);
        Assert.HasCount(1, transientFaults);
        Assert.IsInstanceOfType<TransientTestException>(transientFaults[0].Exception);

        // Ignored exception bypasses retries and goes straight to DLQ
        await endpoint.SendAsync(new RetryTestCommand("ignore-me", "fatal"), TestContext.CancellationToken);
        SentMessageRecord? ignoredSent = await harness.Sent.FirstOrDefaultAsync(
            r => r.Message is RetryTestCommand { Id: "ignore-me" },
            TestContext.CancellationToken);
        Assert.IsNotNull(ignoredSent);
        DeadLetteredMessageRecord? ignoredDlq = await harness.DeadLettered.FirstOrDefaultAsync(
            r => r.DeadLetterEnvelope.OriginalEnvelope?.MessageId == ignoredSent.MessageId
                && r.Reason == DeadLetterReason.NonRetryableException,
            TestContext.CancellationToken);
        Assert.IsNotNull(ignoredDlq);
        Assert.AreEqual(0, ignoredDlq.DeadLetterEnvelope.Fault.RetryAttempts);

        // Non-handled exception type also skips retries
        await endpoint.SendAsync(new RetryTestCommand("unhandled-ex", "other"), TestContext.CancellationToken);
        IReadOnlyList<FaultedMessageRecord> otherFaults = await harness.Faulted.SelectAsync(
            r => r.Message is RetryTestCommand { Id: "unhandled-ex" },
            TestContext.CancellationToken);
        Assert.HasCount(1, otherFaults);
        Assert.IsInstanceOfType<InvalidOperationException>(otherFaults[0].Exception);
    }

    // Scenario 6: Tier 2 delayed redelivery driven instantaneously via ManualTimeProvider.Advance(...) (including sb-redelivery-count & exhaustion to DLQ)
    [TestMethod]
    public async Task DelayedRedelivery_FiresOnManualTimeAdvanceIncrementsHeaderAndExhaustsToDlq()
    {
        var manualTime = new ManualTimeProvider();
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("delayed-ep", ep =>
            {
                ep.ConfigureConsumer<AlwaysFailConsumer>();
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(17), TimeSpan.FromSeconds(43)));
            }),
            h =>
            {
                h.TimeProvider = manualTime;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("delayed-ep", TestContext.CancellationToken);
        await endpoint.SendAsync(new RetryTestCommand("redeliver-exhaust", "always"), TestContext.CancellationToken);

        // Initial delivery faults immediately (redelivery attempt 0)
        Assert.IsTrue(await harness.Faulted.AnyAsync(r => r.RedeliveryAttempt == 0, TestContext.CancellationToken));
        Assert.AreEqual(0, harness.DeadLettered.Count);

        // Advance past first 17s interval -> redelivery attempt 1 (avoids colliding with 10s heartbeat timer)
        await manualTime.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(17), cancellationToken: TestContext.CancellationToken);
        manualTime.Advance(TimeSpan.FromSeconds(17));
        FaultedMessageRecord? redelivery1 = await harness.Faulted.FirstOrDefaultAsync(r => r.RedeliveryAttempt == 1, TestContext.CancellationToken);
        Assert.IsNotNull(redelivery1);
        Assert.AreEqual("1", redelivery1.Envelope?.Headers[ServiceBrokerHeaders.RedeliveryCount]);

        // Advance past second 43s interval -> redelivery attempt 2 -> exhausted to DLQ (avoids colliding with 30s lease/shutdown timers)
        await manualTime.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(43), cancellationToken: TestContext.CancellationToken);
        manualTime.Advance(TimeSpan.FromSeconds(43));
        FaultedMessageRecord? redelivery2 = await harness.Faulted.FirstOrDefaultAsync(r => r.RedeliveryAttempt == 2, TestContext.CancellationToken);
        Assert.IsNotNull(redelivery2);
        Assert.AreEqual("2", redelivery2.Envelope?.Headers[ServiceBrokerHeaders.RedeliveryCount]);

        DeadLetteredMessageRecord? dlq = await harness.DeadLettered.FirstOrDefaultAsync(
            r => r.Reason == DeadLetterReason.RetryExhausted,
            TestContext.CancellationToken);
        Assert.IsNotNull(dlq);
        Assert.AreEqual(2, dlq.DeadLetterEnvelope.Fault.RedeliveryAttempts);
        Assert.AreEqual("2", dlq.DeadLetterEnvelope.OriginalEnvelope?.Headers[ServiceBrokerHeaders.RedeliveryCount]);
    }

    // Scenario 7: Tier 3 poison quarantine (DeadLetterReason.PoisonMessageQuarantined) when SimulatePoisonGuard is enabled
    [TestMethod]
    public async Task SimulateDeliveryAbandon_RequeuesBelowThresholdAndQuarantinesAsPoison()
    {
        using var gate = new AbandonGate();
        var services = new ServiceCollection();
        services.AddSingleton(gate);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("poison-ep", ep =>
            {
                ep.PoisonRollbackThreshold = 2;
                ep.ConfigureConsumer<AbandonGateConsumer>();
            }),
            h => h.SimulatePoisonGuard = true);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("poison-ep", TestContext.CancellationToken);
        await endpoint.SendAsync(new AbandonCommand("p-1"), TestContext.CancellationToken);

        try
        {
            string firstDeliveryId = await gate.NextDeliveryAsync(TestContext.CancellationToken);
            Assert.IsTrue(await harness.SimulateDeliveryAbandonAsync(firstDeliveryId, TestContext.CancellationToken));
            Assert.AreEqual(0, harness.DeadLettered.Count, "First abandon below threshold 2 must requeue, not quarantine.");

            string secondDeliveryId = await gate.NextDeliveryAsync(TestContext.CancellationToken);
            Assert.AreEqual(firstDeliveryId, secondDeliveryId, "Requeued delivery must retain its delivery identity.");
            Assert.IsTrue(await harness.SimulateDeliveryAbandonAsync(secondDeliveryId, TestContext.CancellationToken));

            DeadLetteredMessageRecord? dlq = await harness.DeadLettered.FirstOrDefaultAsync(
                r => r.Reason == DeadLetterReason.PoisonMessageQuarantined,
                TestContext.CancellationToken);
            Assert.IsNotNull(dlq);
            Assert.AreEqual("poison-ep", dlq.EndpointName);
        }
        finally
        {
            gate.ReleaseAll.TrySetResult();
        }

        // Verify fallback to TestHarnessOptions.DefaultPoisonRollbackThreshold when endpoint threshold is not overridden (default 3)
        var fallbackServices = new ServiceCollection();
        fallbackServices.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("poison-fallback", ep => ep.ConfigureConsumer<AbandonGateConsumer>()),
            h =>
            {
                h.SimulatePoisonGuard = true;
                h.DefaultPoisonRollbackThreshold = 1;
            });

        await using ServiceProvider fallbackProvider = fallbackServices.BuildServiceProvider();
        ITestHarness fallbackHarness = fallbackProvider.GetRequiredService<ITestHarness>();
        await fallbackHarness.StartAsync(TestContext.CancellationToken);

        InMemoryBrokerState state = fallbackProvider.GetRequiredService<InMemoryBrokerState>();
        var dummyReg = new ClientEndpointRegistration(
            "poison-fallback-default",
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(1),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 0,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);
        state.RegisterEndpoint(dummyReg);
        await using InMemoryConsumeStream stream = state.OpenConsumeStream(dummyReg);
        await state.InjectRawEnvelopeAsync("poison-fallback-default", Encoding.UTF8.GetBytes("{}"), cancellationToken: TestContext.CancellationToken);
        await foreach (ConsumeServerEvent evt in stream.ReadEventsAsync(TestContext.CancellationToken))
        {
            if (evt.Kind == ConsumeServerEventKind.Delivery && evt.Delivery is not null)
            {
                Assert.IsTrue(await state.SimulateDeliveryAbandonAsync(evt.Delivery.DeliveryId, cancellationToken: TestContext.CancellationToken));
                break;
            }
        }

        Assert.IsTrue(await fallbackHarness.DeadLettered.AnyAsync(
            r => r.EndpointName == "poison-fallback-default" && r.Reason == DeadLetterReason.PoisonMessageQuarantined,
            TestContext.CancellationToken));
    }

    // Scenario 8: Corrupt raw envelope (InjectRawEnvelopeAsync) -> DeadLetterReason.DeserializationFailed + RawBodyBase64
    [TestMethod]
    public async Task InjectRawEnvelope_WithCorruptJson_DeadLettersWithRawBodyBase64()
    {
        byte[] corruptBytes = Encoding.UTF8.GetBytes("{not-valid-json");
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(cfg =>
            cfg.ReceiveEndpoint("raw-ep", ep => ep.ConfigureConsumer<DownstreamCommandConsumer>()));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.InjectRawEnvelopeAsync("raw-ep", corruptBytes, cancellationToken: TestContext.CancellationToken);

        DeadLetteredMessageRecord? dlq = await harness.DeadLettered.FirstOrDefaultAsync(
            r => r.Reason == DeadLetterReason.DeserializationFailed,
            TestContext.CancellationToken);
        Assert.IsNotNull(dlq);
        Assert.AreEqual(Convert.ToBase64String(corruptBytes), dlq.DeadLetterEnvelope.RawBodyBase64);
        Assert.IsNull(dlq.DeadLetterEnvelope.OriginalEnvelope);
    }

    // Scenario 9: Expired TTL (Discard & MoveToDeadLetter) and Unhandled (Discard & MoveToDeadLetter)
    [TestMethod]
    public async Task ExpiredAndUnhandledPolicies_RespectDiscardAndMoveToDeadLetter()
    {
        var manualTime = new ManualTimeProvider();
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.ReceiveEndpoint("expired-discard", ep =>
                {
                    ep.ExpiredMessagePolicy = ExpiredMessagePolicy.Discard;
                    ep.ConfigureConsumer<DownstreamCommandConsumer>();
                });
                cfg.ReceiveEndpoint("expired-dlq", ep =>
                {
                    ep.ExpiredMessagePolicy = ExpiredMessagePolicy.MoveToDeadLetter;
                    ep.ConfigureConsumer<DownstreamCommandConsumer>();
                });
                cfg.ReceiveEndpoint("unhandled-discard", ep =>
                {
                    ep.UnhandledMessagePolicy = UnhandledMessagePolicy.Discard;
                    ep.ConfigureConsumer<OrderEventConcreteConsumer>();
                });
                cfg.ReceiveEndpoint("unhandled-dlq", ep =>
                {
                    ep.UnhandledMessagePolicy = UnhandledMessagePolicy.MoveToDeadLetter;
                    ep.ConfigureConsumer<OrderEventConcreteConsumer>();
                });
            },
            h =>
            {
                h.TimeProvider = manualTime;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        await harness.StartAsync(TestContext.CancellationToken);

        byte[] expiredBytes = CreateRawEnvelopeBytes(
            serializer,
            registry,
            new DownstreamCommand("exp-1"),
            sentAt: manualTime.GetUtcNow().AddMinutes(-10),
            expiresAt: manualTime.GetUtcNow().AddMinutes(-1));

        await harness.InjectRawEnvelopeAsync("expired-discard", expiredBytes, cancellationToken: TestContext.CancellationToken);
        await harness.InjectRawEnvelopeAsync("expired-dlq", expiredBytes, cancellationToken: TestContext.CancellationToken);

        ISendEndpoint unhandledDiscard = await harness.Bus.GetSendEndpointAsync("unhandled-discard", TestContext.CancellationToken);
        await unhandledDiscard.SendAsync(new DownstreamCommand("u-1"), TestContext.CancellationToken);

        ISendEndpoint unhandledDlq = await harness.Bus.GetSendEndpointAsync("unhandled-dlq", TestContext.CancellationToken);
        await unhandledDlq.SendAsync(new DownstreamCommand("u-2"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.DeadLettered.AnyAsync(
            r => r.EndpointName == "expired-dlq" && r.Reason == DeadLetterReason.MessageExpired,
            TestContext.CancellationToken));
        Assert.IsTrue(await harness.DeadLettered.AnyAsync(
            r => r.EndpointName == "unhandled-dlq" && r.Reason == DeadLetterReason.UnhandledMessageType,
            TestContext.CancellationToken));

        IReadOnlyList<DeadLetteredMessageRecord> allDlq = await harness.DeadLettered.SelectAsync(cancellationToken: TestContext.CancellationToken);
        Assert.IsFalse(allDlq.Any(static r => r.EndpointName == "expired-discard"));
        Assert.IsFalse(allDlq.Any(static r => r.EndpointName == "unhandled-discard"));
        Assert.AreEqual(0, harness.Consumed.Count);
    }

    // Scenario 10: Custom IConsumeFilter/ISendFilter/IPublishFilter + IMessageUpcaster execution
    [TestMethod]
    public async Task CustomFiltersAndUpcaster_ExecuteAcrossSendPublishAndConsumePipelines()
    {
        var trace = new FilterTrace();
        var services = new ServiceCollection();
        services.AddSingleton(trace);
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddSendFilter<RecordingSendFilter>();
            cfg.AddPublishFilter<RecordingPublishFilter>();
            cfg.AddConsumeFilter<RecordingConsumeFilter>();
            cfg.AddMessageUpcaster<LegacyCommandUpcaster>();
            cfg.ReceiveEndpoint("upcast-ep", ep =>
            {
                ep.ConfigureConsumer<UpcastedCommandConsumer>();
                ep.ConfigureConsumer<OrderEventConcreteConsumer>();
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("upcast-ep", TestContext.CancellationToken);
        await endpoint.SendAsync(new UpgradedCommand("sent-v2", FromUpcaster: false), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new OrderCreatedEvent("pub-1", 42m), TestContext.CancellationToken);

        Assert.IsTrue(await harness.Consumed.AnyAsync<UpgradedCommand>(m => m.Value == "sent-v2", TestContext.CancellationToken));
        Assert.IsTrue(await harness.Consumed.AnyAsync<OrderCreatedEvent>(e => e.OrderId == "pub-1", TestContext.CancellationToken));

        // Inject a v1 wire envelope directly to trigger LegacyCommandUpcaster -> UpgradedCommand (v2)
        var v1Envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = LegacyCommandUpcaster.SourceUrn,
            MessageTypes = [LegacyCommandUpcaster.SourceUrn],
            SchemaVersion = 1,
            SentAt = harness.TimeProvider.GetUtcNow(),
            SourceService = "//servicebroker.net/services/test-sender",
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(),
            Payload = serializer.SerializePayload(new LegacyCommandV1("legacy-value"), typeof(LegacyCommandV1)),
        };
        await harness.InjectRawEnvelopeAsync("upcast-ep", serializer.SerializeEnvelope(v1Envelope), cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await harness.Consumed.AnyAsync<UpgradedCommand>(m => m.Value == "legacy-value" && m.FromUpcaster, TestContext.CancellationToken));
        CollectionAssert.Contains(trace.Events.ToList(), "send");
        CollectionAssert.Contains(trace.Events.ToList(), "publish");
        CollectionAssert.Contains(trace.Events.ToList(), "consume");
    }

    // Scenario 11: GetConsumerHarness<TConsumer>() scoping when multiple consumers exist
    [TestMethod]
    public async Task GetConsumerHarness_ScopesConsumedAndFaultedToSpecificConsumer()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.ReceiveEndpoint("ep-a", ep => ep.ConfigureConsumer<ConsumerAlpha>());
                cfg.ReceiveEndpoint("ep-b", ep => ep.ConfigureConsumer<ConsumerBeta>());
            },
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint epA = await harness.Bus.GetSendEndpointAsync("ep-a", TestContext.CancellationToken);
        ISendEndpoint epB = await harness.Bus.GetSendEndpointAsync("ep-b", TestContext.CancellationToken);
        await epA.SendAsync(new AlphaCommand("a-1"), TestContext.CancellationToken);
        await epB.SendAsync(new BetaCommand("b-1"), TestContext.CancellationToken);
        await epB.SendAsync(new BetaCommand("fail"), TestContext.CancellationToken);

        IConsumerTestHarness<ConsumerAlpha> alphaHarness = harness.GetConsumerHarness<ConsumerAlpha>();
        IConsumerTestHarness<ConsumerBeta> betaHarness = harness.GetConsumerHarness<ConsumerBeta>();

        Assert.IsTrue(await alphaHarness.Consumed.AnyAsync<AlphaCommand>(m => m.Id == "a-1", TestContext.CancellationToken));
        Assert.IsTrue(await betaHarness.Consumed.AnyAsync<BetaCommand>(m => m.Id == "b-1", TestContext.CancellationToken));
        Assert.IsTrue(await betaHarness.Faulted.AnyAsync<BetaCommand>(m => m.Id == "fail", TestContext.CancellationToken));

        IReadOnlyList<ConsumedMessageRecord> alphaConsumed = await alphaHarness.Consumed.SelectAsync(cancellationToken: TestContext.CancellationToken);
        Assert.HasCount(1, alphaConsumed);
        Assert.AreEqual(0, alphaHarness.Faulted.Count);
        Assert.IsFalse(alphaConsumed.Any(static r => r.Message is BetaCommand));
    }

    // Scenario 12: Max message size enforcement (MessageTooLargeException)
    [TestMethod]
    public async Task Send_ExceedingMaxMessageSize_ThrowsMessageTooLargeException()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg => cfg.UseBrokerService(opt => opt.MaxMessageSizeBytes = 1024),
            h => h.EnforceMaxMessageSize = true);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("size-ep", TestContext.CancellationToken);
        string oversized = new('x', 2048);

        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(
            () => endpoint.SendAsync(new DownstreamCommand(oversized), TestContext.CancellationToken));
    }

    // Scenario 13: Graceful StopAsync/DisposeAsync, idempotent StartAsync/StopAsync, and overriding AddServiceBrokerClient
    [TestMethod]
    public async Task LifecycleAndOverride_IsIdempotentAndOverridesExistingClient()
    {
        var services = new ServiceCollection();

        // Register real gRPC client first, then override transport via AddServiceBrokerTestHarness()
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://nonexistent.invalid:5001"));
            cfg.ReceiveEndpoint("override-ep", ep => ep.ConfigureConsumer<DownstreamCommandConsumer>());
        });
        services.AddServiceBrokerTestHarness();

        ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        // Idempotent StartAsync
        await harness.StartAsync(TestContext.CancellationToken);
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("override-ep", TestContext.CancellationToken);
        await endpoint.SendAsync(new DownstreamCommand("override-ok"), TestContext.CancellationToken);
        Assert.IsTrue(await harness.Consumed.AnyAsync<DownstreamCommand>(m => m.Id == "override-ok", TestContext.CancellationToken));

        // Idempotent StopAsync & DisposeAsync
        await harness.StopAsync(TestContext.CancellationToken);
        await harness.StopAsync(TestContext.CancellationToken);
        await harness.DisposeAsync();
        await harness.DisposeAsync();
        await provider.DisposeAsync();
    }

    [TestMethod]
    public async Task SendHeartbeatAsync_ExtendsLeaseOnVirtualTimeAndEmitsLeaseExtendedEvent()
    {
        var manualTime = new ManualTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(configureHarness: h =>
        {
            h.TimeProvider = manualTime;
            h.DeliveryLeaseDuration = TimeSpan.FromSeconds(45);
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        InMemoryBrokerState brokerState = provider.GetRequiredService<InMemoryBrokerState>();
        var hbReg = new ClientEndpointRegistration(
            "hb-ep",
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(1),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 3,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);
        brokerState.RegisterEndpoint(hbReg);
        await using InMemoryConsumeStream hbStream = brokerState.OpenConsumeStream(hbReg);
        await brokerState.InjectRawEnvelopeAsync("hb-ep", Encoding.UTF8.GetBytes("{}"), cancellationToken: TestContext.CancellationToken);

        ConsumeServerEvent? deliveryEvent = null;
        ConsumeServerEvent? leaseExtendedEvent = null;
        await foreach (ConsumeServerEvent evt in hbStream.ReadEventsAsync(TestContext.CancellationToken))
        {
            if (evt.Kind == ConsumeServerEventKind.Delivery && evt.Delivery is not null)
            {
                deliveryEvent = evt;
                manualTime.Advance(TimeSpan.FromSeconds(10));
                await hbStream.SendHeartbeatAsync(evt.Delivery.DeliveryId, TestContext.CancellationToken);
            }
            else if (evt.Kind == ConsumeServerEventKind.LeaseExtended)
            {
                leaseExtendedEvent = evt;
                break;
            }
        }

        Assert.IsNotNull(deliveryEvent);
        Assert.IsNotNull(leaseExtendedEvent);
        Assert.AreEqual(deliveryEvent.Delivery!.DeliveryId, leaseExtendedEvent.DeliveryId);
        Assert.AreEqual(manualTime.GetUtcNow().AddSeconds(45), leaseExtendedEvent.NewLeaseExpiresAt);
    }

    [TestMethod]
    public async Task ServiceProvider_WithValidateScopesAndValidateOnBuild_ResolvesCleanly()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(cfg =>
            cfg.ReceiveEndpoint("di-ep", ep => ep.ConfigureConsumer<DownstreamCommandConsumer>()));

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("di-ep", TestContext.CancellationToken);
        await endpoint.SendAsync(new DownstreamCommand("di-ok"), TestContext.CancellationToken);
        Assert.IsTrue(await harness.Consumed.AnyAsync<DownstreamCommand>(m => m.Id == "di-ok", TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task FactoryRegisteredClientSnapshot_UsesFallbackTransportSettlementObservation()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://nonexistent.invalid:5001"));
            cfg.ReceiveEndpoint("factory-ep", ep => ep.ConfigureConsumer<DownstreamCommandConsumer>());
        });

        // Simulate a factory-registered ClientConfigurationSnapshot so EnsureObserverFilterForExistingClient cannot rewrite it.
        ServiceDescriptor snapshotDescriptor = services.Single(static d => d.ServiceType == typeof(ClientConfigurationSnapshot));
        var snapshotInstance = (ClientConfigurationSnapshot)snapshotDescriptor.ImplementationInstance!;
        services.Remove(snapshotDescriptor);
        services.AddSingleton(_ => snapshotInstance);

        services.AddServiceBrokerTestHarness();

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("factory-ep", TestContext.CancellationToken);
        await endpoint.SendAsync(new DownstreamCommand("fallback-ok"), TestContext.CancellationToken);
        Assert.IsTrue(await harness.Consumed.AnyAsync<DownstreamCommand>(m => m.Id == "fallback-ok", TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task SendBatch_ExceedingMaxBatchPayloadBytes_ThrowsAndSimulatePoisonGuardDisabledRequeues()
    {
        var batchServices = new ServiceCollection();
        batchServices.AddServiceBrokerTestHarness(
            cfg => cfg.UseBrokerService(opt =>
            {
                opt.MaxMessageSizeBytes = 2048;
                opt.MaxBatchPayloadBytes = 1024;
            }),
            h => h.EnforceMaxMessageSize = true);

        await using ServiceProvider batchProvider = batchServices.BuildServiceProvider();
        ITestHarness batchHarness = batchProvider.GetRequiredService<ITestHarness>();
        await batchHarness.StartAsync(TestContext.CancellationToken);
        ISendEndpoint batchEndpoint = await batchHarness.Bus.GetSendEndpointAsync("batch-size-ep", TestContext.CancellationToken);

        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(() => batchEndpoint.SendBatchAsync(
            [
                new DownstreamCommand(new string('a', 400)),
                new DownstreamCommand(new string('b', 400)),
            ],
            cancellationToken: TestContext.CancellationToken));

        using var gate = new AbandonGate();
        var noPoisonServices = new ServiceCollection();
        noPoisonServices.AddSingleton(gate);
        noPoisonServices.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("no-poison-ep", ep =>
            {
                ep.PoisonRollbackThreshold = 1;
                ep.ConfigureConsumer<AbandonGateConsumer>();
            }),
            h =>
            {
                h.SimulatePoisonGuard = false;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(120);
            });

        await using ServiceProvider noPoisonProvider = noPoisonServices.BuildServiceProvider();
        ITestHarness noPoisonHarness = noPoisonProvider.GetRequiredService<ITestHarness>();
        await noPoisonHarness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint noPoisonEndpoint = await noPoisonHarness.Bus.GetSendEndpointAsync("no-poison-ep", TestContext.CancellationToken);
        await noPoisonEndpoint.SendAsync(new AbandonCommand("requeue-always"), TestContext.CancellationToken);

        try
        {
            string delivery1 = await gate.NextDeliveryAsync(TestContext.CancellationToken);
            Assert.IsTrue(await noPoisonHarness.SimulateDeliveryAbandonAsync(delivery1, TestContext.CancellationToken));
            string delivery2 = await gate.NextDeliveryAsync(TestContext.CancellationToken);
            Assert.AreEqual(delivery1, delivery2);
            Assert.AreEqual(0, noPoisonHarness.DeadLettered.Count);
        }
        finally
        {
            gate.ReleaseAll.TrySetResult();
        }
    }

    [TestMethod]
    public async Task PendingRequest_OnDiscardDeadLetterOrPoisonQuarantine_FaultsInsteadOfHanging()
    {
        var manualTime = new ManualTimeProvider();
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.ReceiveEndpoint("req-unhandled-discard", ep =>
                {
                    ep.UnhandledMessagePolicy = UnhandledMessagePolicy.Discard;
                    ep.ConfigureConsumer<OrderEventConcreteConsumer>();
                });
                cfg.ReceiveEndpoint("req-unhandled-dlq", ep =>
                {
                    ep.UnhandledMessagePolicy = UnhandledMessagePolicy.MoveToDeadLetter;
                    ep.ConfigureConsumer<OrderEventConcreteConsumer>();
                });
            },
            h =>
            {
                h.TimeProvider = manualTime;
                h.SimulatePoisonGuard = true;
                h.DefaultPoisonRollbackThreshold = 1;
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        IRequestClient<LookupOrder> discardClient = harness.CreateRequestClient<LookupOrder>("req-unhandled-discard", TimeSpan.FromMinutes(1));
        RequestFaultException discardFault = await Assert.ThrowsExactlyAsync<RequestFaultException>(
            () => discardClient.GetResponseAsync<OrderFound>(new LookupOrder("discard"), TestContext.CancellationToken));
        Assert.AreEqual(nameof(ClientNackAction.Discard), discardFault.ErrorCode);

        IRequestClient<LookupOrder> dlqClient = harness.CreateRequestClient<LookupOrder>("req-unhandled-dlq", TimeSpan.FromMinutes(1));
        RequestFaultException dlqFault = await Assert.ThrowsExactlyAsync<RequestFaultException>(
            () => dlqClient.GetResponseAsync<OrderFound>(new LookupOrder("dlq"), TestContext.CancellationToken));
        Assert.AreEqual(nameof(DeadLetterReason.UnhandledMessageType), dlqFault.ErrorCode);

        // Poison quarantine on an in-flight request completes the caller with RequestFaultException
        InMemoryBrokerState brokerState = provider.GetRequiredService<InMemoryBrokerState>();
        var poisonReqReg = new ClientEndpointRegistration(
            "req-poison",
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(1),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 1,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);
        brokerState.RegisterEndpoint(poisonReqReg);
        await using InMemoryConsumeStream poisonStream = brokerState.OpenConsumeStream(poisonReqReg);

        InMemoryPendingRequest pending = brokerState.EnqueueRequest(
            "req-poison",
            Guid.CreateVersion7(),
            Encoding.UTF8.GetBytes("{}"));

        await foreach (ConsumeServerEvent evt in poisonStream.ReadEventsAsync(TestContext.CancellationToken))
        {
            if (evt.Kind == ConsumeServerEventKind.Delivery && evt.Delivery is not null)
            {
                Assert.IsTrue(await brokerState.SimulateDeliveryAbandonAsync(evt.Delivery.DeliveryId, "poison", TestContext.CancellationToken));
                break;
            }
        }

        BrokerRequestTransportResponse response = await pending.ResponseTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsTrue(response.IsFault);
        Assert.IsTrue(await harness.DeadLettered.AnyAsync(
            r => r.EndpointName == "req-poison" && r.Reason == DeadLetterReason.PoisonMessageQuarantined,
            TestContext.CancellationToken));
    }

    private static byte[] CreateRawEnvelopeBytes<TMessage>(
        IMessageSerializer serializer,
        MessageTypeRegistry registry,
        TMessage message,
        DateTimeOffset sentAt,
        DateTimeOffset? expiresAt)
        where TMessage : class
    {
        RegisteredMessageType reg = registry.Register<TMessage>();
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SchemaVersion = 1,
            SentAt = sentAt,
            ExpiresAt = expiresAt,
            SourceService = "//servicebroker.net/services/test-sender",
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(),
            Payload = serializer.SerializePayload(message, typeof(TMessage)),
        };

        return serializer.SerializeEnvelope(envelope).ToArray();
    }

    [MessageType("urn:message:testing:iorder-event:v1")]
    private interface IOrderEvent
    {
        string OrderId { get; }
    }

    [MessageType("urn:message:testing:order-event-base:v1")]
    private abstract record OrderEventBase(string OrderId) : IOrderEvent;

    [MessageType("urn:message:testing:order-created:v1")]
    private sealed record OrderCreatedEvent(string OrderId, decimal Total) : OrderEventBase(OrderId);

    [MessageType("urn:message:testing:partitioned-command:v1")]
    private sealed record PartitionedCommand(string Id, string PartitionKey);

    [MessageType("urn:message:testing:lookup-order:v1")]
    private sealed record LookupOrder(string OrderId);

    [MessageType("urn:message:testing:order-found:v1")]
    private sealed record OrderFound(string OrderId);

    [MessageType("urn:message:testing:order-not-found:v1")]
    private sealed record OrderNotFound(string OrderId);

    [MessageType("urn:message:testing:forward-command:v1")]
    private sealed record ForwardCommand(string Id);

    [MessageType("urn:message:testing:downstream-command:v1")]
    private sealed record DownstreamCommand(string Id);

    [MessageType("urn:message:testing:retry-command:v1")]
    private sealed record RetryTestCommand(string Id, string Mode);

    [MessageType("urn:message:testing:abandon-command:v1")]
    private sealed record AbandonCommand(string Id);

    [MessageType("urn:message:testing:legacy-command:v1")]
    private sealed record LegacyCommandV1(string Value);

    [MessageType("urn:message:testing:upgraded-command:v2")]
    private sealed record UpgradedCommand(string Value, bool FromUpcaster);

    [MessageType("urn:message:testing:alpha-command:v1")]
    private sealed record AlphaCommand(string Id);

    [MessageType("urn:message:testing:beta-command:v1")]
    private sealed record BetaCommand(string Id);

    private sealed class TransientTestException(string message) : Exception(message);

    private sealed class FatalTestException(string message) : Exception(message);

    private sealed class PartitionOrderingGate
    {
        public TaskCompletionSource A1Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource B1Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource A2Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseA1 { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class PartitionedOrderConsumer(PartitionOrderingGate gate) : IConsumer<PartitionedCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<PartitionedCommand> context, CancellationToken cancellationToken = default)
        {
            switch (context.Message.Id)
            {
                case "A1":
                    gate.A1Entered.TrySetResult();
                    await gate.ReleaseA1.Task.WaitAsync(cancellationToken);
                    break;
                case "B1":
                    gate.B1Entered.TrySetResult();
                    break;
                case "A2":
                    gate.A2Entered.TrySetResult();
                    break;
            }
        }
    }

    private sealed class OrderEventInterfaceConsumer : IConsumer<IOrderEvent>
    {
        public Task ConsumeAsync(ConsumeContext<IOrderEvent> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class OrderEventBaseConsumer : IConsumer<OrderEventBase>
    {
        public Task ConsumeAsync(ConsumeContext<OrderEventBase> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class OrderEventConcreteConsumer : IConsumer<OrderCreatedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderCreatedEvent> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class OrderLookupConsumer : IConsumer<LookupOrder>
    {
        public Task ConsumeAsync(ConsumeContext<LookupOrder> context, CancellationToken cancellationToken = default) =>
            context.Message.OrderId switch
            {
                "found" => context.RespondAsync(new OrderFound("found"), cancellationToken),
                "missing" => context.RespondAsync(new OrderNotFound("missing"), cancellationToken),
                _ => throw new InvalidOperationException("Lookup failed for boom."),
            };
    }

    private sealed class SlowLookupGate
    {
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SlowLookupConsumer(SlowLookupGate gate) : IConsumer<LookupOrder>
    {
        public Task ConsumeAsync(ConsumeContext<LookupOrder> context, CancellationToken cancellationToken = default) =>
            gate.Release.Task.WaitAsync(cancellationToken);
    }

    private sealed class FlakyForwardState
    {
        private int _attempts;

        public int Attempts => Volatile.Read(ref _attempts);

        public int NextAttempt() => Interlocked.Increment(ref _attempts);
    }

    private sealed class ForwardingOrderConsumer(FlakyForwardState state) : IConsumer<ForwardCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<ForwardCommand> context, CancellationToken cancellationToken = default)
        {
            int attempt = state.NextAttempt();
            ISendEndpoint downstream = await context.GetSendEndpointAsync("downstream", cancellationToken);
            await downstream.SendAsync(new DownstreamCommand(context.Message.Id), cancellationToken);
            await context.PublishAsync(new OrderCreatedEvent(context.Message.Id, 99m), cancellationToken);

            if (attempt == 1)
            {
                throw new InvalidOperationException("Simulated failure after buffering outgoing messages.");
            }
        }
    }

    private sealed class DownstreamCommandConsumer : IConsumer<DownstreamCommand>
    {
        public Task ConsumeAsync(ConsumeContext<DownstreamCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ImmediateRetryState
    {
        private int _transientAttempts;

        public int NextTransientAttempt() => Interlocked.Increment(ref _transientAttempts);
    }

    private sealed class ImmediateRetryConsumer(ImmediateRetryState state) : IConsumer<RetryTestCommand>
    {
        public Task ConsumeAsync(ConsumeContext<RetryTestCommand> context, CancellationToken cancellationToken = default) =>
            context.Message.Mode switch
            {
                "transient" when state.NextTransientAttempt() == 1 => throw new TransientTestException("Retry once."),
                "fatal" => throw new FatalTestException("Never retry."),
                "other" => throw new InvalidOperationException("Not matched by Handle<T>."),
                _ => Task.CompletedTask,
            };
    }

    private sealed class AlwaysFailConsumer : IConsumer<RetryTestCommand>
    {
        public Task ConsumeAsync(ConsumeContext<RetryTestCommand> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Permanent consumer failure.");
    }

    private sealed class AbandonGate : IDisposable
    {
        private readonly ConcurrentQueue<string> _seen = new();
        private readonly SemaphoreSlim _signal = new(0);

        public TaskCompletionSource ReleaseAll { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Record(string deliveryId)
        {
            _seen.Enqueue(deliveryId);
            _signal.Release();
        }

        public async Task<string> NextDeliveryAsync(CancellationToken cancellationToken)
        {
            await _signal.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
            return _seen.TryDequeue(out string? id)
                ? id
                : throw new InvalidOperationException("Expected recorded delivery ID.");
        }

        public void Dispose() => _signal.Dispose();
    }

    private sealed class AbandonGateConsumer(AbandonGate gate) : IConsumer<AbandonCommand>
    {
        public Task ConsumeAsync(ConsumeContext<AbandonCommand> context, CancellationToken cancellationToken = default)
        {
            gate.Record(context.BrokerInfo.DeliveryId);
            return gate.ReleaseAll.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class FilterTrace
    {
        public ConcurrentQueue<string> Events { get; } = new();
    }

    private sealed class RecordingSendFilter(FilterTrace trace) : ISendFilter
    {
        public Task InvokeAsync(
            SendContext context,
            Func<SendContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default)
        {
            trace.Events.Enqueue("send");
            return next(context, cancellationToken);
        }
    }

    private sealed class RecordingPublishFilter(FilterTrace trace) : IPublishFilter
    {
        public Task InvokeAsync(
            SendContext context,
            Func<SendContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default)
        {
            trace.Events.Enqueue("publish");
            return next(context, cancellationToken);
        }
    }

    private sealed class RecordingConsumeFilter(FilterTrace trace) : IConsumeFilter
    {
        public Task InvokeAsync(
            ConsumeContext context,
            Func<ConsumeContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default)
        {
            trace.Events.Enqueue("consume");
            return next(context, cancellationToken);
        }
    }

    private sealed class LegacyCommandUpcaster : IMessageUpcaster
    {
        public const string SourceUrn = "urn:message:testing:legacy-command:v1";

        public string SourceMessageType => SourceUrn;

        public string TargetMessageType => "urn:message:testing:upgraded-command:v2";

        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers)
        {
            string value = payload["value"]?.GetValue<string>() ?? payload["Value"]?.GetValue<string>() ?? string.Empty;
            return new JsonObject
            {
                ["value"] = value,
                ["fromUpcaster"] = true,
            };
        }
    }

    private sealed class UpcastedCommandConsumer : IConsumer<UpgradedCommand>
    {
        public Task ConsumeAsync(ConsumeContext<UpgradedCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ConsumerAlpha : IConsumer<AlphaCommand>
    {
        public Task ConsumeAsync(ConsumeContext<AlphaCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class ConsumerBeta : IConsumer<BetaCommand>
    {
        public Task ConsumeAsync(ConsumeContext<BetaCommand> context, CancellationToken cancellationToken = default) =>
            context.Message.Id == "fail"
                ? throw new InvalidOperationException("Beta failed.")
                : Task.CompletedTask;
    }
}
