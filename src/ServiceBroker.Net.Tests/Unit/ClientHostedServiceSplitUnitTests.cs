using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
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
/// Unit tests for Item #1 Waves 3–4 covering <see cref="StreamDeliveryTracker"/>,
/// <see cref="DeliveryLeaseHeartbeater"/>, <see cref="DeliveryExecutionCoordinator"/>,
/// <see cref="ConsumeStreamWorker"/>, and <see cref="ServiceBrokerClientHostedService"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientHostedServiceSplitUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void StreamDeliveryTracker_RecordLeaseExpiry_IsMonotonicAndUnregisterRemovesEntry()
    {
        var tracker = new StreamDeliveryTracker();
        var baseTime = new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero);

        Assert.IsNull(tracker.TryGetLeaseExpiry("del-1"));

        // Extended lease arrives before initial delivery with a shorter lease: longer wins.
        DateTimeOffset extended = baseTime.AddSeconds(120);
        tracker.RecordLeaseExpiry("del-1", extended);
        tracker.RecordLeaseExpiry("del-1", baseTime.AddMilliseconds(400));

        Assert.AreEqual(extended, tracker.TryGetLeaseExpiry("del-1"));

        // Subsequent even longer extension updates monotonic high-water mark.
        DateTimeOffset furtherExtended = baseTime.AddSeconds(240);
        tracker.RecordLeaseExpiry("del-1", furtherExtended);
        Assert.AreEqual(furtherExtended, tracker.TryGetLeaseExpiry("del-1"));

        tracker.UnregisterDelivery("del-1");
        Assert.IsNull(tracker.TryGetLeaseExpiry("del-1"));
    }

    [TestMethod]
    public void StreamDeliveryTracker_FlagsTransitionAtomically()
    {
        var tracker = new StreamDeliveryTracker();

        Assert.IsFalse(tracker.IsDraining);
        Assert.IsFalse(tracker.IsRequestsClosing);

        tracker.MarkDraining();
        Assert.IsTrue(tracker.IsDraining);
        Assert.IsFalse(tracker.IsRequestsClosing);

        tracker.MarkRequestsClosing();
        Assert.IsTrue(tracker.IsDraining);
        Assert.IsTrue(tracker.IsRequestsClosing);
    }

    [TestMethod]
    public async Task StreamDeliveryTracker_WaitForInFlightAsync_CompletesWhenTasksFinishAndBoundsOnTimeout()
    {
        var timeProvider = new FakeTimerTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));
        var tracker = new StreamDeliveryTracker();

        // Empty tracker returns immediately without creating timers.
        await tracker.WaitForInFlightAsync(TimeSpan.FromSeconds(5), timeProvider, TestContext.CancellationToken);
        Assert.AreEqual(0, timeProvider.TimerCount);

        // Task completes before timeout.
        var tcs1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        tracker.TrackInFlight("del-1", tcs1.Task);
        Task waitCompleted = tracker.WaitForInFlightAsync(TimeSpan.FromSeconds(5), timeProvider, TestContext.CancellationToken);
        tcs1.SetResult();
        await waitCompleted.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Incomplete task exits cleanly once graceTimeout fires on TimeProvider.
        var timeoutTimeProvider = new FakeTimerTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));
        tracker.CompleteInFlight("del-1");
        var neverCompletes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        tracker.TrackInFlight("del-2", neverCompletes.Task);

        Task waitTimedOut = tracker.WaitForInFlightAsync(TimeSpan.FromSeconds(2), timeoutTimeProvider, TestContext.CancellationToken);
        FakeTimer timer = await timeoutTimeProvider.WaitForNextTimerAsync(TestContext.CancellationToken);
        Assert.AreEqual(TimeSpan.FromSeconds(2), timer.DueTime);
        timer.Fire();

        await waitTimedOut.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
    }

    [TestMethod]
    public void DeliveryLeaseHeartbeater_StartIfEnabled_ReturnsNullWithZeroTimersForDisabledIntervals()
    {
        var now = new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimerTimeProvider(now);
        var heartbeater = new DeliveryLeaseHeartbeater(timeProvider);
        var tracker = new StreamDeliveryTracker();
        var stream = new StubConsumeStream();

        TimeSpan[] disabledIntervals =
        [
            Timeout.InfiniteTimeSpan,
            TimeSpan.Zero,
            TimeSpan.FromSeconds(-1),
        ];

        foreach (TimeSpan interval in disabledIntervals)
        {
            Task? task = heartbeater.StartIfEnabled(
                stream,
                "del-optout",
                now.AddSeconds(30),
                interval,
                tracker,
                TestContext.CancellationToken);

            Assert.IsNull(task);
        }

        Assert.AreEqual(0, timeProvider.TimerCount);
        Assert.IsEmpty(stream.Heartbeats);
    }

    [TestMethod]
    public void DeliveryLeaseHeartbeater_ComputeInterval_AdaptsNearExpiryAndClampsToBounds()
    {
        var now = new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimerTimeProvider(now);
        var tracker = new StreamDeliveryTracker();
        TimeSpan configured = TimeSpan.FromSeconds(10);

        // Remaining >= 2 * configured -> full configured interval.
        Assert.AreEqual(
            configured,
            DeliveryLeaseHeartbeater.ComputeInterval(tracker, "del-1", now.AddSeconds(20), configured, timeProvider));

        // Remaining < 2 * configured -> remaining / 3.0 (e.g. 15s / 3 = 5s).
        Assert.AreEqual(
            TimeSpan.FromSeconds(5),
            DeliveryLeaseHeartbeater.ComputeInterval(tracker, "del-1", now.AddSeconds(15), configured, timeProvider));

        // Very short remaining -> clamped to minimum 100ms.
        Assert.AreEqual(
            TimeSpan.FromMilliseconds(100),
            DeliveryLeaseHeartbeater.ComputeInterval(tracker, "del-1", now.AddMilliseconds(90), configured, timeProvider));

        // When configured < 100ms and remaining < 2 * configured -> clamped up-cap is configured.
        TimeSpan shortConfigured = TimeSpan.FromMilliseconds(20);
        Assert.AreEqual(
            shortConfigured,
            DeliveryLeaseHeartbeater.ComputeInterval(tracker, "del-1", now.AddMilliseconds(30), shortConfigured, timeProvider));

        // Expired lease (remaining <= 0) -> configured interval.
        Assert.AreEqual(
            configured,
            DeliveryLeaseHeartbeater.ComputeInterval(tracker, "del-1", now.AddSeconds(-5), configured, timeProvider));

        // Tracker entry overrides shorter fallback.
        tracker.RecordLeaseExpiry("del-1", now.AddSeconds(30));
        Assert.AreEqual(
            configured,
            DeliveryLeaseHeartbeater.ComputeInterval(tracker, "del-1", now.AddSeconds(1), configured, timeProvider));
    }

    [TestMethod]
    public async Task DeliveryLeaseHeartbeater_StartIfEnabled_SendsHeartbeatAndStopsOnCancellationOrStreamError()
    {
        var now = new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero);
        var timeProvider = new FakeTimerTimeProvider(now);
        var heartbeater = new DeliveryLeaseHeartbeater(timeProvider);
        var tracker = new StreamDeliveryTracker();
        var stream = new StubConsumeStream();

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        Task? loopTask = heartbeater.StartIfEnabled(
            stream,
            "del-hb",
            now.AddSeconds(60),
            TimeSpan.FromSeconds(10),
            tracker,
            cts.Token);

        Assert.IsNotNull(loopTask);

        FakeTimer firstTimer = await timeProvider.WaitForNextTimerAsync(TestContext.CancellationToken);
        Assert.AreEqual(TimeSpan.FromSeconds(10), firstTimer.DueTime);
        firstTimer.Fire();

        FakeTimer secondTimer = await timeProvider.WaitForNextTimerAsync(TestContext.CancellationToken);
        Assert.AreEqual(TimeSpan.FromSeconds(10), secondTimer.DueTime);
        Assert.AreEqual(1, stream.Heartbeats.Count);
        Assert.IsTrue(stream.Heartbeats.TryPeek(out string? heartbeatDeliveryId));
        Assert.AreEqual("del-hb", heartbeatDeliveryId);

        await cts.CancelAsync();
        await loopTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Stream failure exits loop cleanly without faulting returned task.
        var failingStream = new StubConsumeStream
        {
            OnSendHeartbeatAsync = static (_, _) => Task.FromException(new InvalidOperationException("stream dropped")),
        };
        Task? failingLoopTask = heartbeater.StartIfEnabled(
            failingStream,
            "del-hb-err",
            now.AddSeconds(60),
            TimeSpan.FromSeconds(10),
            tracker,
            TestContext.CancellationToken);

        Assert.IsNotNull(failingLoopTask);
        FakeTimer errTimer = await timeProvider.WaitForNextTimerAsync(TestContext.CancellationToken);
        errTimer.Fire();
        await failingLoopTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task DeliveryExecutionCoordinator_ExecuteDeliveryAsync_SendsAckAndNackGrantsCreditAndUnregistersLease()
    {
        var loggerProvider = new RecordingLoggerProvider();
        await using ServiceProvider sp = BuildClientServiceProvider<AckAndForwardConsumer>(loggerProvider);

        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        var coordinator = CreateCoordinator(dispatcher, config, loggerProvider);

        // 1. ACK with downstream sends/publishes grants 1 credit and unregisters lease.
        var tracker = new StreamDeliveryTracker();
        var stream = new StubConsumeStream();
        ReceivedClientDelivery ackDelivery = CreateDelivery(sp, "del-ack-1", new TestItem("ok"));

        await coordinator.ExecuteDeliveryAsync(
            config.Endpoints[0],
            stream,
            tracker,
            ackDelivery,
            CancellationToken.None,
            TestContext.CancellationToken);

        Assert.HasCount(1, stream.Settlements);
        Assert.IsTrue(stream.Settlements[0].IsAck);
        Assert.AreEqual(1, stream.GrantedCredits);
        Assert.IsNull(tracker.TryGetLeaseExpiry("del-ack-1"));
        Assert.IsEmpty(loggerProvider.Entries);

        // 2. Consumer failure produces NACK settlement, grants 1 credit, and unregisters lease.
        await using ServiceProvider nackSp = BuildClientServiceProvider<ThrowingConsumer>(loggerProvider);
        ClientConfigurationSnapshot nackConfig = nackSp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher nackDispatcher = nackSp.GetRequiredService<MessageDispatcher>();
        var nackCoordinator = CreateCoordinator(nackDispatcher, nackConfig, loggerProvider);

        var nackStream = new StubConsumeStream();
        ReceivedClientDelivery nackDelivery = CreateDelivery(nackSp, "del-nack-1", new TestItem("boom"));

        await nackCoordinator.ExecuteDeliveryAsync(
            nackConfig.Endpoints[0],
            nackStream,
            tracker,
            nackDelivery,
            CancellationToken.None,
            TestContext.CancellationToken);

        Assert.HasCount(1, nackStream.Settlements);
        Assert.IsFalse(nackStream.Settlements[0].IsAck);
        Assert.AreEqual(1, nackStream.GrantedCredits);
        Assert.IsNull(tracker.TryGetLeaseExpiry("del-nack-1"));
        Assert.IsEmpty(loggerProvider.Entries);
    }

    [TestMethod]
    public async Task DeliveryExecutionCoordinator_ExecuteDeliveryAsync_SkipsCreditGrantWhenDrainingClosingOrStopping()
    {
        var loggerProvider = new RecordingLoggerProvider();
        await using ServiceProvider sp = BuildClientServiceProvider<AckAndForwardConsumer>(loggerProvider);

        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        var coordinator = CreateCoordinator(dispatcher, config, loggerProvider);

        // 1. Draining tracker skips credit grant.
        var drainingTracker = new StreamDeliveryTracker();
        drainingTracker.MarkDraining();
        var drainingStream = new StubConsumeStream();

        await coordinator.ExecuteDeliveryAsync(
            config.Endpoints[0],
            drainingStream,
            drainingTracker,
            CreateDelivery(sp, "del-drain", new TestItem("ok")),
            CancellationToken.None,
            TestContext.CancellationToken);

        Assert.HasCount(1, drainingStream.Settlements);
        Assert.AreEqual(0, drainingStream.GrantedCredits);

        // 2. RequestsClosing tracker skips credit grant.
        var closingTracker = new StreamDeliveryTracker();
        closingTracker.MarkRequestsClosing();
        var closingStream = new StubConsumeStream();

        await coordinator.ExecuteDeliveryAsync(
            config.Endpoints[0],
            closingStream,
            closingTracker,
            CreateDelivery(sp, "del-closing", new TestItem("ok")),
            CancellationToken.None,
            TestContext.CancellationToken);

        Assert.HasCount(1, closingStream.Settlements);
        Assert.AreEqual(0, closingStream.GrantedCredits);

        // 3. Cancelled stopAcceptingToken skips credit grant.
        using var stopAcceptingCts = new CancellationTokenSource();
        await stopAcceptingCts.CancelAsync();
        var stoppingTracker = new StreamDeliveryTracker();
        var stoppingStream = new StubConsumeStream();

        await coordinator.ExecuteDeliveryAsync(
            config.Endpoints[0],
            stoppingStream,
            stoppingTracker,
            CreateDelivery(sp, "del-stopping", new TestItem("ok")),
            stopAcceptingCts.Token,
            TestContext.CancellationToken);

        Assert.HasCount(1, stoppingStream.Settlements);
        Assert.AreEqual(0, stoppingStream.GrantedCredits);
        Assert.IsEmpty(loggerProvider.Entries);
    }

    [TestMethod]
    public async Task DeliveryExecutionCoordinator_ExecuteDeliveryAsync_SuppressesEventId3003OnCancellationAndLogsUnexpectedTransportFailure()
    {
        var loggerProvider = new RecordingLoggerProvider();
        await using ServiceProvider sp = BuildClientServiceProvider<AckAndForwardConsumer>(loggerProvider);

        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        var coordinator = CreateCoordinator(dispatcher, config, loggerProvider);

        // 1. OperationCanceledException when stopAcceptingToken is cancelled suppresses EventId 3003.
        using var stopAcceptingCts = new CancellationTokenSource();
        var cancellingStream = new StubConsumeStream
        {
            OnGrantCreditsAsync = async (_, ct) =>
            {
                await stopAcceptingCts.CancelAsync();
                ct.ThrowIfCancellationRequested();
            },
        };
        var cancelTracker = new StreamDeliveryTracker();

        await coordinator.ExecuteDeliveryAsync(
            config.Endpoints[0],
            cancellingStream,
            cancelTracker,
            CreateDelivery(sp, "del-cancel", new TestItem("ok")),
            stopAcceptingCts.Token,
            TestContext.CancellationToken);

        Assert.IsFalse(loggerProvider.Entries.Any(static e => e.EventId.Id == 3003));
        Assert.IsNull(cancelTracker.TryGetLeaseExpiry("del-cancel"));

        // 2. Unexpected transport exception logs EventId 3003 under DeliveryExecutionCoordinator category and cleans up lease.
        var failingStream = new StubConsumeStream
        {
            OnSendSettlementAsync = static (_, _) => Task.FromException(new InvalidOperationException("transport failed")),
        };
        var failTracker = new StreamDeliveryTracker();

        await coordinator.ExecuteDeliveryAsync(
            config.Endpoints[0],
            failingStream,
            failTracker,
            CreateDelivery(sp, "del-fail", new TestItem("ok")),
            CancellationToken.None,
            TestContext.CancellationToken);

        (string Category, LogLevel Level, EventId EventId, string Message)[] errorEntries =
            [.. loggerProvider.Entries.Where(static e => e.EventId.Id == 3003)];
        Assert.HasCount(1, errorEntries);
        Assert.AreEqual(typeof(DeliveryExecutionCoordinator).FullName, errorEntries[0].Category);
        Assert.AreEqual(LogLevel.Error, errorEntries[0].Level);
        Assert.IsNull(failTracker.TryGetLeaseExpiry("del-fail"));
    }

    [TestMethod]
    public async Task ConsumeStreamWorker_IgnoresLateDeliveryAfterCompleteRequestsAsyncWithZeroConsumerCallsAndZero3003Logs()
    {
        var loggerProvider = new RecordingLoggerProvider();
        var counter = new ConsumerInvocationCounter();
        var stream = new EventChannelConsumeStream();
        var transport = new ScriptedTransport([_ => Task.FromResult<IBrokerConsumeStream>(stream)]);

        await using ServiceProvider sp = BuildClientServiceProvider<CountingConsumer>(
            loggerProvider,
            services => services.AddSingleton(counter),
            transport);

        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        DeliveryExecutionCoordinator coordinator = CreateCoordinator(
            sp.GetRequiredService<MessageDispatcher>(),
            config,
            loggerProvider);
        var stateTracker = new EndpointStreamStateTracker();

        var worker = new ConsumeStreamWorker(
            config.Endpoints[0],
            transport,
            coordinator,
            stateTracker,
            config.Options.ReconnectMinDelay,
            config.Options.ReconnectMaxDelay,
            TimeProvider.System,
            loggerProvider.CreateTypedLogger<ConsumeStreamWorker>());

        using var stopAcceptingCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        using var abortCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);

        await worker.ConnectInitialAsync(abortCts.Token, TestContext.CancellationToken);
        Assert.AreEqual(EndpointStreamState.Connected, stateTracker.GetEndpointState("split-ep"));
        worker.StartSupervisor(stopAcceptingCts.Token, abortCts.Token);

        await stopAcceptingCts.CancelAsync();
        await worker.CompleteRequestsAsync();
        Assert.IsTrue(stream.RequestsCompleted);

        // Simulate late delivery arriving in the half-close window after CompleteRequestsAsync()
        stream.PushEvent(new ConsumeServerEvent(
            ConsumeServerEventKind.Delivery,
            Delivery: CreateDelivery(sp, "del-late-after-close", new TestItem("late"))));
        stream.CompleteEvents();

        await worker.AwaitPumpExitAsync().WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.FinalizeAsync();

        Assert.AreEqual(0, counter.Count, "Late delivery after CompleteRequestsAsync must not invoke IConsumer<T>.");
        Assert.IsEmpty(stream.Settlements, "Late delivery after CompleteRequestsAsync must not send a settlement.");
        Assert.IsFalse(
            loggerProvider.Entries.Any(static e => e.EventId.Id == 3003),
            "Late delivery after CompleteRequestsAsync must not log EventId 3003.");
        Assert.AreEqual(EndpointStreamState.Stopped, stateTracker.GetEndpointState("split-ep"));
    }

    [TestMethod]
    public async Task ConsumeStreamWorker_ReconnectReplaysRegistrationTransitionsStateAndDisposesHungLateOpenStream()
    {
        // Part A: Reconnect replays RegisterEndpointAsync and uses TryTransitionState(Reconnecting -> Connected)
        var loggerProvider = new RecordingLoggerProvider();
        var timeProvider = new FakeTimerTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));
        var reconnectedStream = new EventChannelConsumeStream();
        int registerCalls = 0;
        var transport = new ScriptedTransport(
            [
                _ => Task.FromResult<IBrokerConsumeStream>(reconnectedStream),
            ],
            onRegisterEndpointAsync: (_, _) =>
            {
                if (Interlocked.Increment(ref registerCalls) == 1)
                {
                    return Task.FromException(new BrokerUnavailableException("startup outage"));
                }

                return Task.CompletedTask;
            });

        await using ServiceProvider sp = BuildClientServiceProvider<AckAndForwardConsumer>(loggerProvider, null, transport);
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        DeliveryExecutionCoordinator coordinator = CreateCoordinator(
            sp.GetRequiredService<MessageDispatcher>(),
            config,
            loggerProvider);
        var stateTracker = new EndpointStreamStateTracker();

        var worker = new ConsumeStreamWorker(
            config.Endpoints[0],
            transport,
            coordinator,
            stateTracker,
            TimeSpan.FromMilliseconds(50),
            TimeSpan.FromMilliseconds(50),
            timeProvider,
            loggerProvider.CreateTypedLogger<ConsumeStreamWorker>());

        using var stopAcceptingCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        using var abortCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);

        await worker.ConnectInitialAsync(abortCts.Token, TestContext.CancellationToken);
        Assert.AreEqual(EndpointStreamState.Reconnecting, stateTracker.GetEndpointState("split-ep"));

        worker.StartSupervisor(stopAcceptingCts.Token, abortCts.Token);

        FakeTimer reconnectTimer = await timeProvider.WaitForNextTimerAsync(TestContext.CancellationToken);
        Assert.AreEqual(TimeSpan.FromMilliseconds(50), reconnectTimer.DueTime);
        reconnectTimer.Fire();

        await reconnectedStream.WaitUntilReadingStartedAsync(TestContext.CancellationToken);
        Assert.AreEqual(2, transport.RegisterCount, "Reconnect must replay RegisterEndpointAsync.");
        Assert.AreEqual(EndpointStreamState.Connected, stateTracker.GetEndpointState("split-ep"));
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId.Id == 4002));

        // Verify TryTransitionState guard: if state is already Stopped, a reconnecting transition cannot resurrect Connected
        Assert.IsFalse(stateTracker.TryTransitionState("split-ep", EndpointStreamState.Reconnecting, EndpointStreamState.Connected));

        await stopAcceptingCts.CancelAsync();
        await worker.CompleteRequestsAsync();
        reconnectedStream.CompleteEvents();
        await worker.AwaitPumpExitAsync().WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.FinalizeAsync();
        Assert.AreEqual(EndpointStreamState.Stopped, stateTracker.GetEndpointState("split-ep"));

        // Part B: Hung OpenConsumeStreamAsync during reconnect cancels cleanly on stop and disposes late stream
        var lateOpenTcs = new TaskCompletionSource<IBrokerConsumeStream>(TaskCreationOptions.RunContinuationsAsynchronously);
        var openStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hungTransport = new ScriptedTransport([
            _ =>
            {
                openStarted.TrySetResult();
                return lateOpenTcs.Task;
            },
        ]);

        var timeProviderB = new FakeTimerTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));
        var stateTrackerB = new EndpointStreamStateTracker();
        var workerB = new ConsumeStreamWorker(
            config.Endpoints[0],
            hungTransport,
            coordinator,
            stateTrackerB,
            TimeSpan.FromMilliseconds(25),
            TimeSpan.FromMilliseconds(25),
            timeProviderB,
            loggerProvider.CreateTypedLogger<ConsumeStreamWorker>());

        // Simulate initial outage without calling ConnectInitialAsync failure path by seeding Reconnecting
        stateTrackerB.SetInitialState("split-ep", EndpointStreamState.Reconnecting);
        using var stopCtsB = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        using var abortCtsB = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        workerB.StartSupervisor(stopCtsB.Token, abortCtsB.Token);

        FakeTimer timerB = await timeProviderB.WaitForNextTimerAsync(TestContext.CancellationToken);
        timerB.Fire();
        await openStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        await stopCtsB.CancelAsync();
        await workerB.AwaitPumpExitAsync().WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await workerB.FinalizeAsync();

        var lateStream = new EventChannelConsumeStream();
        lateOpenTcs.TrySetResult(lateStream);
        await lateStream.DisposedTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task ConsumeStreamWorker_AbruptStreamDropCancelsInFlightDeliveryBeforeDisposingStream()
    {
        var loggerProvider = new RecordingLoggerProvider();
        var consumerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumerSawCancellation = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var stream = new EventChannelConsumeStream();
        var gate = new DropCancellationGate(consumerStarted, consumerSawCancellation, stream);

        var reconnectOpenEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reconnectHoldTcs = new TaskCompletionSource<IBrokerConsumeStream>(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = new ScriptedTransport([
            _ => Task.FromResult<IBrokerConsumeStream>(stream),
            _ =>
            {
                reconnectOpenEntered.TrySetResult();
                return reconnectHoldTcs.Task;
            },
        ]);

        await using ServiceProvider sp = BuildClientServiceProvider<DropObservingConsumer>(
            loggerProvider,
            services => services.AddSingleton(gate),
            transport);

        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        DeliveryExecutionCoordinator coordinator = CreateCoordinator(
            sp.GetRequiredService<MessageDispatcher>(),
            config,
            loggerProvider);
        var stateTracker = new EndpointStreamStateTracker();
        var timeProvider = new FakeTimerTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));

        var worker = new ConsumeStreamWorker(
            config.Endpoints[0],
            transport,
            coordinator,
            stateTracker,
            TimeSpan.FromMilliseconds(10),
            TimeSpan.FromMilliseconds(10),
            timeProvider,
            loggerProvider.CreateTypedLogger<ConsumeStreamWorker>());

        using var stopAcceptingCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        using var abortCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);

        await worker.ConnectInitialAsync(abortCts.Token, TestContext.CancellationToken);
        worker.StartSupervisor(stopAcceptingCts.Token, abortCts.Token);

        stream.PushEvent(new ConsumeServerEvent(
            ConsumeServerEventKind.Delivery,
            Delivery: CreateDelivery(sp, "del-abrupt-drop", new TestItem("work"))));

        await consumerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        stream.FailEvents(new IOException("abrupt gRPC stream drop"));

        bool disposedBeforeConsumerObservedCancel = await consumerSawCancellation.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsFalse(disposedBeforeConsumerObservedCancel, "Stream must not be disposed before in-flight consumer token cancels and completes.");

        await stream.DisposedTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.AreEqual(EndpointStreamState.Reconnecting, stateTracker.GetEndpointState("split-ep"));

        FakeTimer reconnectTimer;
        do
        {
            reconnectTimer = await timeProvider.WaitForNextTimerAsync(TestContext.CancellationToken);
        }
        while (reconnectTimer.DueTime != TimeSpan.FromMilliseconds(10));
        reconnectTimer.Fire();
        await reconnectOpenEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        await stopAcceptingCts.CancelAsync();
        await worker.AwaitPumpExitAsync().WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.FinalizeAsync();
        reconnectHoldTcs.TrySetCanceled();
    }

    [TestMethod]
    public async Task HostedServiceAndWorker_EventIds2005And4004LogLongDurationsWithoutOverflow()
    {
        var loggerProvider = new RecordingLoggerProvider();
        var timeProvider = new FakeTimerTimeProvider(new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero));
        var transport = new ScriptedTransport([
            _ => Task.FromException<IBrokerConsumeStream>(new BrokerUnavailableException("broker down")),
        ]);

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "long-duration-log-test";
                opt.DeliveryLeaseHeartbeatInterval = Timeout.InfiniteTimeSpan;
                opt.ReconnectMinDelay = TimeSpan.FromDays(30); // 2,592,000,000 ms > int.MaxValue
                opt.ReconnectMaxDelay = TimeSpan.FromDays(30);
            });
            cfg.ReceiveEndpoint("long-ep", ep =>
            {
                ep.UseImmediateRetry(r => r.Interval(1, TimeSpan.FromDays(30_000))); // 2,592,000,000 s > int.MaxValue
                ep.ConfigureConsumer<AckAndForwardConsumer>();
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        try
        {
            FakeTimer timer = await timeProvider.WaitForNextTimerAsync(TestContext.CancellationToken);
            Assert.AreEqual(TimeSpan.FromDays(30), timer.DueTime);

            (string Category, LogLevel Level, EventId EventId, string Message)[] warning2005 =
                [.. loggerProvider.Entries.Where(static e => e.EventId.Id == 2005)];
            Assert.HasCount(1, warning2005);
            Assert.AreEqual(typeof(ServiceBrokerClientHostedService).FullName, warning2005[0].Category);
            Assert.Contains("2592000000s", warning2005[0].Message, StringComparison.Ordinal);

            (string Category, LogLevel Level, EventId EventId, string Message)[] warning4004 =
                [.. loggerProvider.Entries.Where(static e => e.EventId.Id == 4004)];
            Assert.HasCount(1, warning4004);
            Assert.AreEqual(typeof(ConsumeStreamWorker).FullName, warning4004[0].Category);
            Assert.Contains("2592000000 ms", warning4004[0].Message, StringComparison.Ordinal);
        }
        finally
        {
            await hosted.StopAsync(TestContext.CancellationToken);
        }
    }

    private static DeliveryExecutionCoordinator CreateCoordinator(
        MessageDispatcher dispatcher,
        ClientConfigurationSnapshot config,
        RecordingLoggerProvider loggerProvider)
    {
        ILogger<DeliveryExecutionCoordinator> logger = loggerProvider.CreateTypedLogger<DeliveryExecutionCoordinator>();
        return new DeliveryExecutionCoordinator(
            dispatcher,
            new DeliveryLeaseHeartbeater(TimeProvider.System),
            config.Options.DeliveryLeaseHeartbeatInterval,
            logger);
    }

    private static ServiceProvider BuildClientServiceProvider<TConsumer>(
        RecordingLoggerProvider loggerProvider,
        Action<IServiceCollection>? configureExtra = null,
        IBrokerGrpcTransport? transport = null)
        where TConsumer : class, IConsumer<TestItem>
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddSingleton<IBrokerGrpcTransport>(transport ?? new NoOpTransport());
        configureExtra?.Invoke(services);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "split-unit-test";
                opt.DeliveryLeaseHeartbeatInterval = Timeout.InfiniteTimeSpan;
            });
            cfg.ReceiveEndpoint("split-ep", ep => ep.ConfigureConsumer<TConsumer>());
        });

        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    private static ReceivedClientDelivery CreateDelivery(IServiceProvider sp, string deliveryId, TestItem item)
    {
        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(serializer.CreateEnvelope(item, registry, "caller"));
        return new ReceivedClientDelivery(
            deliveryId,
            payload,
            new ServiceBrokerReceiveInfo(deliveryId, Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);
    }

    [MessageType("urn:message:split:test-item:v1")]
    private sealed record TestItem(string Value);

    private sealed class AckAndForwardConsumer : IConsumer<TestItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TestItem> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint downstream = await context.GetSendEndpointAsync("downstream-q", cancellationToken);
            await downstream.SendAsync(new TestItem("fwd"), cancellationToken: cancellationToken);
            await context.PublishAsync(new TestItem("pub"), cancellationToken: cancellationToken);
        }
    }

    private sealed class ThrowingConsumer : IConsumer<TestItem>
    {
        public Task ConsumeAsync(ConsumeContext<TestItem> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("consumer failure");
    }

    private sealed class ConsumerInvocationCounter
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public void Increment() => Interlocked.Increment(ref _count);
    }

    private sealed class CountingConsumer(ConsumerInvocationCounter counter) : IConsumer<TestItem>
    {
        public Task ConsumeAsync(ConsumeContext<TestItem> context, CancellationToken cancellationToken = default)
        {
            counter.Increment();
            return Task.CompletedTask;
        }
    }

    private sealed record DropCancellationGate(
        TaskCompletionSource Started,
        TaskCompletionSource<bool> DisposedBeforeCancelObserved,
        EventChannelConsumeStream Stream);

    private sealed class DropObservingConsumer(DropCancellationGate gate) : IConsumer<TestItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TestItem> context, CancellationToken cancellationToken = default)
        {
            gate.Started.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                gate.DisposedBeforeCancelObserved.TrySetResult(gate.Stream.IsDisposed);
                throw;
            }
        }
    }

    private sealed class EventChannelConsumeStream : IBrokerConsumeStream
    {
        private readonly Channel<ConsumeServerEvent> _events = Channel.CreateUnbounded<ConsumeServerEvent>();
        private readonly TaskCompletionSource _readingStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _requestsCompleted;
        private int _isDisposed;

        public bool RequestsCompleted => Volatile.Read(ref _requestsCompleted) != 0;
        public bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;
        public Task DisposedTask => _disposed.Task;
        public ConcurrentQueue<DeliverySettlementRequest> Settlements { get; } = new();

        public void PushEvent(ConsumeServerEvent serverEvent) => _events.Writer.TryWrite(serverEvent);
        public void CompleteEvents() => _events.Writer.TryComplete();
        public void FailEvents(Exception error) => _events.Writer.TryComplete(error);

        public Task WaitUntilReadingStartedAsync(CancellationToken cancellationToken) =>
            _readingStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            _readingStarted.TrySetResult();
            await foreach (ConsumeServerEvent item in _events.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return item;
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            Settlements.Enqueue(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            Interlocked.Exchange(ref _requestsCompleted, 1);
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            Interlocked.Exchange(ref _isDisposed, 1);
            _events.Writer.TryComplete();
            _disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ScriptedTransport(
        IReadOnlyList<Func<CancellationToken, Task<IBrokerConsumeStream>>> openHandlers,
        Func<ClientEndpointRegistration, CancellationToken, Task>? onRegisterEndpointAsync = null) : IBrokerGrpcTransport
    {
        private int _registerCount;
        private int _openIndex;

        public int RegisterCount => Volatile.Read(ref _registerCount);

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _registerCount);
            return onRegisterEndpointAsync?.Invoke(endpoint, cancellationToken) ?? Task.CompletedTask;
        }

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            int idx = Interlocked.Increment(ref _openIndex) - 1;
            if (idx < openHandlers.Count)
            {
                return openHandlers[idx](cancellationToken);
            }

            return Task.FromException<IBrokerConsumeStream>(new BrokerUnavailableException("no more scripted streams"));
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
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubConsumeStream : IBrokerConsumeStream
    {
        private int _grantedCredits;

        public List<DeliverySettlementRequest> Settlements { get; } = [];
        public ConcurrentQueue<string> Heartbeats { get; } = new();
        public int GrantedCredits => Volatile.Read(ref _grantedCredits);
        public Func<DeliverySettlementRequest, CancellationToken, Task>? OnSendSettlementAsync { get; init; }
        public Func<int, CancellationToken, Task>? OnGrantCreditsAsync { get; init; }
        public Func<string, CancellationToken, Task>? OnSendHeartbeatAsync { get; init; }

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.CompletedTask;
            yield break;
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            if (OnSendSettlementAsync is not null)
            {
                return OnSendSettlementAsync(settlement, cancellationToken);
            }

            Settlements.Add(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken)
        {
            if (OnGrantCreditsAsync is not null)
            {
                return OnGrantCreditsAsync(additionalCredits, cancellationToken);
            }

            Interlocked.Add(ref _grantedCredits, additionalCredits);
            return Task.CompletedTask;
        }

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken)
        {
            if (OnSendHeartbeatAsync is not null)
            {
                return OnSendHeartbeatAsync(deliveryId, cancellationToken);
            }

            Heartbeats.Enqueue(deliveryId);
            return Task.CompletedTask;
        }

        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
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

    private sealed class FakeTimerTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        private readonly Channel<FakeTimer> _timers = Channel.CreateUnbounded<FakeTimer>();
        private int _timerCount;

        public int TimerCount => Volatile.Read(ref _timerCount);

        public override DateTimeOffset GetUtcNow() => utcNow;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Interlocked.Increment(ref _timerCount);
            var timer = new FakeTimer(callback, state, dueTime);
            _timers.Writer.TryWrite(timer);
            return timer;
        }

        public async Task<FakeTimer> WaitForNextTimerAsync(CancellationToken cancellationToken) =>
            await _timers.Reader.ReadAsync(cancellationToken).AsTask().WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
    }

    private sealed class FakeTimer(TimerCallback callback, object? state, TimeSpan dueTime) : ITimer
    {
        private int _disposed;

        public TimeSpan DueTime { get; private set; } = dueTime;

        public void Fire()
        {
            if (Volatile.Read(ref _disposed) == 0)
            {
                callback(state);
            }
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            DueTime = dueTime;
            return Volatile.Read(ref _disposed) == 0;
        }

        public void Dispose() => Interlocked.Exchange(ref _disposed, 1);

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(string Category, LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new RecordingLogger(categoryName, Entries);

        public ILogger<T> CreateTypedLogger<T>() => new TypedRecordingLogger<T>(Entries);

        public void Dispose()
        {
        }

        private sealed class RecordingLogger(
            string categoryName,
            ConcurrentQueue<(string Category, LogLevel Level, EventId EventId, string Message)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((categoryName, logLevel, eventId, formatter(state, exception)));
        }

        private sealed class TypedRecordingLogger<T>(
            ConcurrentQueue<(string Category, LogLevel Level, EventId EventId, string Message)> entries)
            : ILogger<T>
        {
            private readonly RecordingLogger _inner = new(typeof(T).FullName ?? typeof(T).Name, entries);

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => _inner.BeginScope(state);
            public bool IsEnabled(LogLevel logLevel) => _inner.IsEnabled(logLevel);

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                _inner.Log(logLevel, eventId, state, exception, formatter);
        }
    }
}
