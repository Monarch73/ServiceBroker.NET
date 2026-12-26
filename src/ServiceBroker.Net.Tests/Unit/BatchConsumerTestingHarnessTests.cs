using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests verifying Feature #12 (<see cref="IConsumer{TMessage}"/> for <see cref="Batch{TMessage}"/>)
/// parity in <c>ServiceBroker.Net.Testing</c> without Docker or SQL Server.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BatchConsumerTestingHarnessTests
{
    private static readonly string[] ExpectedMessageLimitOrder = ["e1", "e2", "e3"];
    private static readonly string[] ExpectedTimeLimitOrder = ["t1", "t2"];
    private static readonly string[] ExpectedShutdownOrder = ["s1", "s2"];
    private static readonly string[] ExpectedRetryOrder = ["r1", "r2"];
    private static readonly string[] ExpectedFaultIds = ["f1", "f2"];
    private static readonly string[] ExpectedMixedBatchOrder = ["m1", "m2"];
    private static readonly string[] ExpectedIsolationOrder = ["good-1", "good-2"];
    private static readonly string[] ExpectedPartitionOrder = ["p-0", "p-1", "p-2", "p-3"];
    private static readonly string[] ExpectedSingleMixedOrder = ["single-1"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task MessageLimitFlush_RecordsBatchAndIndividualItemsWithoutSerializingBatchWrapper()
    {
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-msg-limit", ep =>
            {
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 3;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("e1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("e2"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("e3"), TestContext.CancellationToken);

        IReadOnlyList<ConsumedMessageRecord> batchRecords = await harness.Consumed
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> itemRecords = await harness.Consumed
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);

        IConsumerTestHarness<HarnessBatchCaptureConsumer> consumerHarness =
            harness.GetConsumerHarness<HarnessBatchCaptureConsumer>();
        IReadOnlyList<ConsumedMessageRecord> consumerBatchRecords = await consumerHarness.Consumed
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> consumerItemRecords = await consumerHarness.Consumed
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(1, capture.Batches);
        Assert.AreEqual(BatchCompletionMode.MessageLimit, capture.Batches[0].Mode);
        CollectionAssert.AreEqual(ExpectedMessageLimitOrder, capture.Batches[0].Ids);

        Assert.HasCount(1, batchRecords);
        Assert.AreEqual("{}", batchRecords[0].Envelope!.Payload.GetRawText());
        CollectionAssert.Contains(batchRecords[0].ConsumerTypes.ToArray(), typeof(HarnessBatchCaptureConsumer));

        Assert.HasCount(3, itemRecords);
        CollectionAssert.AreEqual(
            ExpectedMessageLimitOrder,
            itemRecords.Select(static r => ((HarnessBatchEvent)r.Message!).Id).ToArray());
        Assert.IsTrue(itemRecords.All(static r => r.Envelope!.Payload.GetRawText().Contains("id", StringComparison.OrdinalIgnoreCase)));

        Assert.HasCount(1, consumerBatchRecords);
        Assert.HasCount(3, consumerItemRecords);
    }

    [TestMethod]
    public async Task TimeLimitFlush_ViaManualTimeProvider_FlushesPartialBatchDeterministically()
    {
        var timeProvider = new ManualTimeProvider();
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-time-limit", ep =>
            {
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 5;
                    batch.TimeLimit = TimeSpan.FromSeconds(2);
                });
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("t1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("t2"), TestContext.CancellationToken);

        await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(2), cancellationToken: TestContext.CancellationToken);
        Assert.IsEmpty(capture.Batches);

        timeProvider.Advance(TimeSpan.FromSeconds(2));

        IReadOnlyList<ConsumedMessageRecord> itemRecords = await harness.Consumed
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(1, capture.Batches);
        Assert.AreEqual(BatchCompletionMode.TimeLimit, capture.Batches[0].Mode);
        CollectionAssert.AreEqual(ExpectedTimeLimitOrder, capture.Batches[0].Ids);
        Assert.HasCount(2, itemRecords);
    }

    [TestMethod]
    public async Task ShutdownFlush_OnStopAsync_FlushesBufferedPartialBatch()
    {
        var timeProvider = new ManualTimeProvider();
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-shutdown", ep =>
            {
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 10;
                    batch.TimeLimit = TimeSpan.FromSeconds(30);
                });
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("s1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("s2"), TestContext.CancellationToken);
        await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(30), cancellationToken: TestContext.CancellationToken);

        await harness.StopAsync(TestContext.CancellationToken);

        Assert.HasCount(1, capture.Batches);
        Assert.AreEqual(BatchCompletionMode.Shutdown, capture.Batches[0].Mode);
        CollectionAssert.AreEqual(ExpectedShutdownOrder, capture.Batches[0].Ids);
    }

    [TestMethod]
    public async Task Tier1ImmediateRetry_RetriesSameBatchItemsAndRecordsFaultThenSuccess()
    {
        var state = new FlakyBatchState { FailuresRemaining = 1 };
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-tier1", ep =>
            {
                ep.UseImmediateRetry(r => r.Immediate(2));
                ep.ConfigureBatchConsumer<FlakyBatchConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("r1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("r2"), TestContext.CancellationToken);

        IReadOnlyList<FaultedMessageRecord> faultedBatch = await harness.Faulted
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<FaultedMessageRecord> faultedItems = await harness.Faulted
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> consumedItems = await harness.Consumed
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(2, state.Attempts);
        CollectionAssert.AreEqual(ExpectedRetryOrder, state.AttemptIds[0]);
        CollectionAssert.AreEqual(ExpectedRetryOrder, state.AttemptIds[1]);
        Assert.HasCount(1, faultedBatch);
        Assert.AreEqual(0, faultedBatch[0].RetryAttempt);
        Assert.HasCount(2, faultedItems);
        Assert.HasCount(2, consumedItems);
        Assert.IsTrue(consumedItems.All(static r => r.RetryAttempt == 1));
    }

    [TestMethod]
    public async Task Tier2DelayedRedelivery_RedeliversAllItemsInFailedBatch()
    {
        var timeProvider = new ManualTimeProvider();
        var state = new FlakyBatchState { FailuresRemaining = 1 };
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-tier2", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(5)));
                ep.ConfigureBatchConsumer<FlakyBatchConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("d1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("d2"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.Faulted.AnyAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken));
        // Wait for both failed batch items to arm their delayed-redelivery timers before advancing virtual time.
        await timeProvider.WaitForOneShotTimerAsync(
            TimeSpan.FromSeconds(5),
            expectedCount: 2,
            cancellationToken: TestContext.CancellationToken);

        timeProvider.Advance(TimeSpan.FromSeconds(5));

        IReadOnlyList<ConsumedMessageRecord> consumedItems = await harness.Consumed
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(2, state.Attempts);
        Assert.HasCount(2, consumedItems);
        Assert.IsTrue(consumedItems.All(static r => r.RedeliveryAttempt == 1));
    }

    [TestMethod]
    public async Task Tier4DeadLetterAndPublishFaults_RoutesAllItemsToDlqAndPublishesPerItemFaults()
    {
        var state = new FlakyBatchState { FailuresRemaining = int.MaxValue };
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-tier4", ep =>
            {
                ep.PublishFaults = true;
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(r => r.None());
                ep.ConfigureBatchConsumer<FlakyBatchConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("f1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("f2"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.DeadLettered.AnyAsync(
            static r => r.EndpointName == "batch-tier4",
            TestContext.CancellationToken));

        IReadOnlyList<DeadLetteredMessageRecord> dlq = await harness.DeadLettered
            .SelectAsync(static r => r.EndpointName == "batch-tier4", TestContext.CancellationToken);
        IReadOnlyList<PublishedMessageRecord> faults = await harness.Published
            .SelectAsync<Fault<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(2, dlq);
        Assert.IsTrue(dlq.All(static r => r.Reason == DeadLetterReason.NonRetryableException));
        Assert.HasCount(2, faults);
        CollectionAssert.AreEquivalent(
            ExpectedFaultIds,
            faults.Select(static r => ((Fault<HarnessBatchEvent>)r.Message!).Message.Id).ToArray());
    }

    [TestMethod]
    public async Task Resilience_KillSwitch_TripsAfterBatchFailuresAndStopsSubsequentDelivery()
    {
        var timeProvider = new ManualTimeProvider();
        var state = new FlakyBatchState { FailuresRemaining = int.MaxValue };
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-killswitch", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(r => r.None());
                ep.UseKillSwitch(ks => ks
                    .SetActivationThreshold(1)
                    .SetTripThreshold(0.5)
                    .SetRestartTimeout(TimeSpan.FromSeconds(30))
                    .SetTrackingPeriod(TimeSpan.FromMinutes(1)));
                ep.ConfigureBatchConsumer<FlakyBatchConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("k1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("k2"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.Faulted.AnyAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken));
        await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(30), cancellationToken: TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("k3"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("k4"), TestContext.CancellationToken);

        bool secondBatchFaulted = await harness.Faulted.AnyAsync<HarnessBatchEvent>(
            static m => m.Id == "k3",
            TestContext.CancellationToken);
        Assert.IsFalse(secondBatchFaulted, "Kill switch should pause credit replenishment after tripping.");
        Assert.AreEqual(1, state.Attempts);
    }

    [TestMethod]
    public async Task Resilience_CircuitBreaker_OpensAfterBatchFailureAndFastFailsNextBatch()
    {
        var timeProvider = new ManualTimeProvider();
        var state = new FlakyBatchState { FailuresRemaining = 1 };
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-circuit-breaker", ep =>
            {
                ep.UseImmediateRetry(r => r.None());
                ep.UseDelayedRedelivery(r => r.None());
                ep.UseCircuitBreaker(cb =>
                {
                    cb.ActiveThreshold = 1;
                    cb.TripThreshold = 0.5;
                    cb.ResetInterval = TimeSpan.FromSeconds(30);
                    cb.TrackingPeriod = TimeSpan.FromMinutes(1);
                });
                ep.ConfigureBatchConsumer<FlakyBatchConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("cb1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("cb2"), TestContext.CancellationToken);
        Assert.IsTrue(await harness.Faulted.AnyAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken));

        await harness.Bus.PublishAsync(new HarnessBatchEvent("cb3"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("cb4"), TestContext.CancellationToken);

        IReadOnlyList<FaultedMessageRecord> faults = await harness.Faulted
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(2, faults);
        Assert.AreEqual(1, state.Attempts);
        Assert.IsTrue(faults.Any(static r => r.Exception is CircuitBreakerOpenException));
    }

    [TestMethod]
    public async Task Resilience_RateLimit_ThrottlesSecondBatchUntilWindowAdvances()
    {
        var timeProvider = new ManualTimeProvider();
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-rate-limit", ep =>
            {
                ep.UseRateLimit(1, TimeSpan.FromSeconds(10));
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(20);
                });
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("rl1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("rl2"), TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> firstBatch = await harness.Consumed
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);
        Assert.HasCount(1, firstBatch);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("rl3"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("rl4"), TestContext.CancellationToken);
        await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(10), cancellationToken: TestContext.CancellationToken);
        Assert.HasCount(1, capture.Batches);

        timeProvider.Advance(TimeSpan.FromSeconds(10));

        IReadOnlyList<ConsumedMessageRecord> allItems = await harness.Consumed
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);
        Assert.HasCount(2, capture.Batches);
        Assert.HasCount(4, allItems);
    }

    [TestMethod]
    public async Task Observers_FireReceiveObserverPerDeliveryAndConsumeObserverPerBatch()
    {
        var receiveObserver = new RecordingReceiveObserver();
        var consumeObserver = new RecordingConsumeObserver();
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddSingleton<IReceiveObserver>(receiveObserver);
        services.AddSingleton<IConsumeObserver>(consumeObserver);
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.ReceiveEndpoint("batch-observers", ep =>
                {
                    ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                    {
                        batch.MessageLimit = 3;
                        batch.TimeLimit = TimeSpan.FromSeconds(10);
                    });
                });
            },
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessBatchEvent("o1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("o2"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("o3"), TestContext.CancellationToken);

        _ = await harness.Consumed.SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(3, receiveObserver.PreReceiveCount);
        Assert.AreEqual(3, receiveObserver.PostReceiveCount);
        Assert.AreEqual(0, receiveObserver.FaultCount);
        Assert.AreEqual(1, consumeObserver.PreConsumeCount);
        Assert.AreEqual(1, consumeObserver.PostConsumeCount);
        Assert.AreEqual(0, consumeObserver.FaultCount);
    }

    [TestMethod]
    public async Task MixedTypeEndpoint_DispatchesBatchAndSingleConsumersIndependently()
    {
        var batchCapture = new BatchCaptureState<HarnessBatchEvent>();
        var singleCapture = new SingleCaptureState();
        var services = new ServiceCollection();
        services.AddSingleton(batchCapture);
        services.AddSingleton(singleCapture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-mixed", ep =>
            {
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
                ep.ConfigureConsumer<HarnessSingleOtherConsumer>();
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new HarnessOtherEvent("single-1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("m1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("m2"), TestContext.CancellationToken);

        IReadOnlyList<ConsumedMessageRecord> singles = await harness.Consumed
            .SelectAsync<HarnessOtherEvent>(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> batches = await harness.Consumed
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(1, singles);
        CollectionAssert.AreEqual(ExpectedSingleMixedOrder, singleCapture.Ids.ToArray());
        Assert.HasCount(1, batches);
        CollectionAssert.AreEqual(ExpectedMixedBatchOrder, batchCapture.Batches[0].Ids);
    }

    [TestMethod]
    public async Task PreBatchIsolation_CorruptExpiredUnhandledAndRpcItemsDoNotPoisonHealthyBatch()
    {
        var timeProvider = new ManualTimeProvider();
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-isolation", ep =>
            {
                ep.UnhandledMessagePolicy = UnhandledMessagePolicy.MoveToDeadLetter;
                ep.ExpiredMessagePolicy = ExpiredMessagePolicy.Discard;
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 2;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                });
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        var formatter = new DefaultMessageTypeNameFormatter();
        string validUrn = formatter.FormatMessageType(typeof(HarnessBatchEvent));
        string unhandledUrn = formatter.FormatMessageType(typeof(HarnessOtherEvent));
        await harness.StartAsync(TestContext.CancellationToken);

        // 1. Corrupt JSON envelope
        await harness.InjectRawEnvelopeAsync(
            "batch-isolation",
            Encoding.UTF8.GetBytes("{not-valid-json"),
            cancellationToken: TestContext.CancellationToken);

        // 2. Expired message
        await harness.InjectRawEnvelopeAsync(
            "batch-isolation",
            SerializeEnvelopeBytes(serializer, validUrn, new HarnessBatchEvent("expired"), timeProvider.GetUtcNow().AddMinutes(-5), timeProvider.GetUtcNow().AddMinutes(-1)),
            cancellationToken: TestContext.CancellationToken);

        // 3. Unhandled message type
        await harness.InjectRawEnvelopeAsync(
            "batch-isolation",
            SerializeEnvelopeBytes(serializer, unhandledUrn, new HarnessOtherEvent("unhandled"), timeProvider.GetUtcNow(), expiresAt: null),
            cancellationToken: TestContext.CancellationToken);

        // 4. RPC request (ExpectsResponse == true)
        IRequestClient<HarnessBatchEvent> requestClient = harness.CreateRequestClient<HarnessBatchEvent>(
            "batch-isolation",
            TimeSpan.FromSeconds(5));
        await Assert.ThrowsExactlyAsync<RequestFaultException>(async () =>
            await requestClient.GetResponseAsync<HarnessOtherEvent>(
                new HarnessBatchEvent("rpc-bad"),
                TestContext.CancellationToken));

        // 5. Two healthy messages fill MessageLimit immediately
        await harness.Bus.PublishAsync(new HarnessBatchEvent("good-1"), TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new HarnessBatchEvent("good-2"), TestContext.CancellationToken);

        IReadOnlyList<ConsumedMessageRecord> consumed = await harness.Consumed
            .SelectAsync<HarnessBatchEvent>(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<DeadLetteredMessageRecord> dlq = await harness.DeadLettered
            .SelectAsync(static r => r.EndpointName == "batch-isolation", TestContext.CancellationToken);

        Assert.HasCount(1, capture.Batches);
        CollectionAssert.AreEqual(ExpectedIsolationOrder, capture.Batches[0].Ids);
        Assert.HasCount(2, consumed);
        Assert.IsTrue(dlq.Any(static r => r.Reason == DeadLetterReason.DeserializationFailed));
        Assert.IsTrue(dlq.Any(static r => r.Reason == DeadLetterReason.UnhandledMessageType));
    }

    [TestMethod]
    public async Task PartitionKey_PipelinedBatchDelivery_FillsBatchInStrictFifoOrder()
    {
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-partitioned", ep =>
            {
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 4;
                    batch.TimeLimit = TimeSpan.FromSeconds(30);
                });
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("batch-partitioned", TestContext.CancellationToken);
        for (int i = 0; i < ExpectedPartitionOrder.Length; i++)
        {
            string id = ExpectedPartitionOrder[i];
            await endpoint.SendAsync(
                new HarnessBatchEvent(id),
                static ctx => ctx.PartitionKey = "tenant-42",
                TestContext.CancellationToken);
        }

        IReadOnlyList<ConsumedMessageRecord> batchRecords = await harness.Consumed
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(1, batchRecords);
        Assert.HasCount(1, capture.Batches);
        Assert.AreEqual(BatchCompletionMode.MessageLimit, capture.Batches[0].Mode);
        CollectionAssert.AreEqual(ExpectedPartitionOrder, capture.Batches[0].Ids);
    }

    [TestMethod]
    public async Task PartitionKey_PreQueuedBeforeStartAsync_PreservesStrictFifoOrderInBatch()
    {
        var capture = new BatchCaptureState<HarnessBatchEvent>();
        var services = new ServiceCollection();
        services.AddSingleton(capture);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-prequeued", ep =>
            {
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 4;
                    batch.TimeLimit = TimeSpan.FromSeconds(30);
                });
            }),
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        // Enqueue multiple PartitionKey messages BEFORE StartAsync so InMemoryEndpointQueue dispatches them all at attach time.
        ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("batch-prequeued", TestContext.CancellationToken);
        for (int i = 0; i < ExpectedPartitionOrder.Length; i++)
        {
            string id = ExpectedPartitionOrder[i];
            await endpoint.SendAsync(
                new HarnessBatchEvent(id),
                static ctx => ctx.PartitionKey = "tenant-prequeued",
                TestContext.CancellationToken);
        }

        await harness.StartAsync(TestContext.CancellationToken);

        IReadOnlyList<ConsumedMessageRecord> batchRecords = await harness.Consumed
            .SelectAsync<Batch<HarnessBatchEvent>>(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(1, batchRecords);
        Assert.HasCount(1, capture.Batches);
        Assert.AreEqual(BatchCompletionMode.MessageLimit, capture.Batches[0].Mode);
        CollectionAssert.AreEqual(ExpectedPartitionOrder, capture.Batches[0].Ids);
    }

    [TestMethod]
    public async Task MaxClientCreditsPerStream_ExceedingLimit_ThrowsConfigurationException()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("batch-credit-cap", ep =>
            {
                ep.ConfigureBatchConsumer<HarnessBatchCaptureConsumer, HarnessBatchEvent>(batch =>
                {
                    batch.MessageLimit = 10;
                    batch.ConcurrencyLimit = 2;
                });
            }),
            h => h.MaxClientCreditsPerStream = 16);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await harness.StartAsync(TestContext.CancellationToken));
    }

    private static ReadOnlyMemory<byte> SerializeEnvelopeBytes<TMessage>(
        IMessageSerializer serializer,
        string messageTypeUrn,
        TMessage payload,
        DateTimeOffset sentAt,
        DateTimeOffset? expiresAt)
        where TMessage : class
    {
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = messageTypeUrn,
            MessageTypes = [messageTypeUrn],
            SchemaVersion = 1,
            SentAt = sentAt,
            ExpiresAt = expiresAt,
            SourceService = "urn:service:producer",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(payload, typeof(TMessage)),
        };

        return serializer.SerializeEnvelope(envelope);
    }

    private sealed record HarnessBatchEvent(string Id);

    private sealed record HarnessOtherEvent(string Id);

    private sealed record CapturedBatch(BatchCompletionMode Mode, string[] Ids);

    private sealed class BatchCaptureState<TMessage>
        where TMessage : class
    {
        public List<CapturedBatch> Batches { get; } = [];
    }

    private sealed class SingleCaptureState
    {
        public ConcurrentQueue<string> Ids { get; } = new();
    }

    private sealed class FlakyBatchState
    {
        public int FailuresRemaining { get; set; }
        public int Attempts { get; set; }
        public List<string[]> AttemptIds { get; } = [];
    }

    private sealed class HarnessBatchCaptureConsumer(BatchCaptureState<HarnessBatchEvent> state)
        : IConsumer<Batch<HarnessBatchEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<HarnessBatchEvent>> context, CancellationToken cancellationToken)
        {
            string[] ids = context.Message.Select(static item => item.Message.Id).ToArray();
            lock (state.Batches)
            {
                state.Batches.Add(new CapturedBatch(context.Message.Mode, ids));
            }

            return Task.CompletedTask;
        }
    }

    private sealed class HarnessSingleOtherConsumer(SingleCaptureState state) : IConsumer<HarnessOtherEvent>
    {
        public Task ConsumeAsync(ConsumeContext<HarnessOtherEvent> context, CancellationToken cancellationToken)
        {
            state.Ids.Enqueue(context.Message.Id);
            return Task.CompletedTask;
        }
    }

    private sealed class FlakyBatchConsumer(FlakyBatchState state) : IConsumer<Batch<HarnessBatchEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<HarnessBatchEvent>> context, CancellationToken cancellationToken)
        {
            int attempt;
            bool shouldFail;
            string[] ids = context.Message.Select(static item => item.Message.Id).ToArray();
            lock (state)
            {
                attempt = ++state.Attempts;
                state.AttemptIds.Add(ids);
                shouldFail = attempt <= state.FailuresRemaining;
            }

            if (shouldFail)
            {
                throw new InvalidOperationException($"Simulated batch failure on attempt {attempt}.");
            }

            return Task.CompletedTask;
        }
    }

    private sealed class RecordingReceiveObserver : IReceiveObserver
    {
        private int _preReceiveCount;
        private int _postReceiveCount;
        private int _faultCount;

        public int PreReceiveCount => Volatile.Read(ref _preReceiveCount);
        public int PostReceiveCount => Volatile.Read(ref _postReceiveCount);
        public int FaultCount => Volatile.Read(ref _faultCount);

        public Task PreReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _preReceiveCount);
            return Task.CompletedTask;
        }

        public Task PostReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _postReceiveCount);
            return Task.CompletedTask;
        }

        public Task ReceiveFaultAsync(ReceiveContext context, Exception exception, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _faultCount);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingConsumeObserver : IConsumeObserver
    {
        private int _preConsumeCount;
        private int _postConsumeCount;
        private int _faultCount;

        public int PreConsumeCount => Volatile.Read(ref _preConsumeCount);
        public int PostConsumeCount => Volatile.Read(ref _postConsumeCount);
        public int FaultCount => Volatile.Read(ref _faultCount);

        public Task PreConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            Interlocked.Increment(ref _preConsumeCount);
            return Task.CompletedTask;
        }

        public Task PostConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            Interlocked.Increment(ref _postConsumeCount);
            return Task.CompletedTask;
        }

        public Task ConsumeFaultAsync<TMessage>(ConsumeContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            Interlocked.Increment(ref _faultCount);
            return Task.CompletedTask;
        }
    }
}
