using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Deterministic virtual-time unit tests for <see cref="KillSwitchCoordinator"/> and
/// <see cref="EndpointResilienceRegistry"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class KillSwitchCoordinatorTests
{
    private static readonly KillSwitchState[] ExpectedTrippedStates = [KillSwitchState.Open];
    private static readonly string[] ExpectedRecoveryTransitions =
    [
        ServiceBrokerDiagnostics.ResilienceStates.Open,
        ServiceBrokerDiagnostics.ResilienceStates.HalfOpen,
        ServiceBrokerDiagnostics.ResilienceStates.Closed,
    ];

    [TestMethod]
    public void RecordOutcome_TripsOnlyAtActivationAndTripThreshold_Concurrency1()
    {
        string endpointName = $"ks-trip1-{Guid.NewGuid():N}";
        var transitions = new List<string>();
        var sync = new Lock();

        using var listener = CreateTransitionListener(endpointName, s =>
        {
            lock (sync)
            {
                transitions.Add(s);
            }
        });

        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 4,
            tripThreshold: 0.5,
            restartTimeout: TimeSpan.FromSeconds(30),
            trackingPeriod: TimeSpan.FromMinutes(1));

        using var coordinator = new KillSwitchCoordinator(
            endpointName,
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        var observedStates = new List<KillSwitchState>();
        int grantedProbeCredits = 0;

        coordinator.AttachStreamProbeCallback(
            (credits, _) =>
            {
                Interlocked.Add(ref grantedProbeCredits, credits);
                return Task.CompletedTask;
            },
            observedStates.Add);

        // 1 failure below ActivationThreshold=4 does not trip.
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);

        // Reach 4 total: 1/4 = 25% -> still Closed.
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("d2", ResilienceOutcome.Success));
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("d3", ResilienceOutcome.Success));
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("d4", ResilienceOutcome.Success));
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);

        // 2/5 = 40% -> still Closed.
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("d5", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);

        // 3/6 = 50% -> trips Open, holds 1 credit, returns 0.
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d6", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(KillSwitchState.Open, coordinator.State);
        Assert.AreEqual(1, coordinator.HeldCredits);
        CollectionAssert.AreEqual(ExpectedTrippedStates, observedStates);

        // Advance RestartTimeout -> HalfOpen, dispatches 1 probe credit, decrements HeldCredits to 0.
        timeProvider.Advance(TimeSpan.FromSeconds(30));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
        Assert.AreEqual(0, coordinator.HeldCredits);
        Assert.AreEqual(1, grantedProbeCredits);

        // Claim and succeed probe -> Closed, restores 1 credit.
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-1"));
        Assert.IsFalse(coordinator.TryClaimProbeDelivery("probe-duplicate"));
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("probe-1", ResilienceOutcome.Success));
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);
        Assert.AreEqual(0, coordinator.HeldCredits);

        CollectionAssert.AreEqual(ExpectedRecoveryTransitions, transitions);
    }

    [TestMethod]
    public void HalfOpen_IsolatesStragglersAndRestoresAllHeldCredits_Concurrency4()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 2,
            tripThreshold: 0.5,
            restartTimeout: TimeSpan.FromSeconds(15),
            trackingPeriod: TimeSpan.FromMinutes(1));

        using var coordinator = new KillSwitchCoordinator(
            $"ks-conc4-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        int probeCreditCount = 0;
        coordinator.AttachStreamProbeCallback(
            (credits, _) =>
            {
                Interlocked.Add(ref probeCreditCount, credits);
                return Task.CompletedTask;
            },
            _ => { });

        // 4 deliveries in flight: D1 succeeds (replaced by D5), D2 trips Open (held = 1).
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.Success));
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d2", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(KillSwitchState.Open, coordinator.State);
        Assert.AreEqual(1, coordinator.HeldCredits);

        // D3 and D4 settle while Open -> held = 3 (D5 still in flight).
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d3", ResilienceOutcome.Success));
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d4", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(3, coordinator.HeldCredits);

        // RestartTimeout fires -> HalfOpen, sends 1 probe credit (D6), held = 2 (D5 & D6 in flight).
        timeProvider.Advance(TimeSpan.FromSeconds(15));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
        Assert.AreEqual(2, coordinator.HeldCredits);
        Assert.AreEqual(1, probeCreditCount);

        Assert.IsTrue(coordinator.TryClaimProbeDelivery("d6"));

        // Straggler D5 finishes while HalfOpen -> MUST NOT resolve probe; held = 3, returns 0.
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d5", ResilienceOutcome.Success));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
        Assert.AreEqual(3, coordinator.HeldCredits);

        // Probe D6 succeeds -> Closed, returns 1 + 3 = 4 credits restoring full concurrency!
        Assert.AreEqual(4, coordinator.RecordOutcomeAndGetCreditsToGrant("d6", ResilienceOutcome.Success));
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);
        Assert.AreEqual(0, coordinator.HeldCredits);
    }

    [TestMethod]
    public void HalfOpen_ProbeFailureReArmsTimerAndIgnoredProbeReProbes()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 1,
            tripThreshold: 1.0,
            restartTimeout: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1));

        using var coordinator = new KillSwitchCoordinator(
            $"ks-reprobe-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        int probeDispatches = 0;
        coordinator.AttachStreamProbeCallback(
            (credits, _) =>
            {
                Interlocked.Add(ref probeDispatches, credits);
                return Task.CompletedTask;
            },
            _ => { });

        // Trip Open.
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(1, coordinator.HeldCredits);

        // First probe fails -> re-opens and re-arms timer.
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        Assert.AreEqual(1, probeDispatches);
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-1"));
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("probe-1", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(KillSwitchState.Open, coordinator.State);
        Assert.AreEqual(1, coordinator.HeldCredits);

        // Before RestartTimeout expires, stays Open.
        timeProvider.Advance(TimeSpan.FromSeconds(9));
        Assert.AreEqual(KillSwitchState.Open, coordinator.State);

        // Second probe throws ignored exception -> stays HalfOpen, returns 1 credit to probe next delivery.
        timeProvider.Advance(TimeSpan.FromSeconds(1));
        Assert.AreEqual(2, probeDispatches);
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-2"));
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("probe-2", ResilienceOutcome.Ignored));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);

        // Next delivery claims probe slot and succeeds -> Closed.
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-3"));
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("probe-3", ResilienceOutcome.Success));
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);
    }

    [TestMethod]
    public async Task WaitUntilReconnectAllowedAsync_BlocksWhileOpenAndUnblocksOnHalfOpenOrCancel()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 1,
            tripThreshold: 1.0,
            restartTimeout: TimeSpan.FromSeconds(20),
            trackingPeriod: TimeSpan.FromMinutes(1));

        using var coordinator = new KillSwitchCoordinator(
            $"ks-reconnect-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        // Returns immediately when Closed.
        await coordinator.WaitUntilReconnectAllowedAsync();

        // Trip Open.
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.TrackedFailure));

        using var cts = new CancellationTokenSource();
        Task canceledWait = coordinator.WaitUntilReconnectAllowedAsync(cts.Token);
        Task liveWait = coordinator.WaitUntilReconnectAllowedAsync();
        Assert.IsFalse(liveWait.IsCompleted);

        await cts.CancelAsync();
        await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => canceledWait);
        Assert.IsFalse(liveWait.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(20));
        await liveWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
    }

    [TestMethod]
    public async Task DetachAndReattach_ResetsHeldCreditsAndDispatchesPendingProbeOnReattach()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 1,
            tripThreshold: 1.0,
            restartTimeout: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1));

        using var coordinator = new KillSwitchCoordinator(
            $"ks-detach-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        int stream1Credits = 0;
        coordinator.AttachStreamProbeCallback(
            (credits, _) =>
            {
                Interlocked.Add(ref stream1Credits, credits);
                return Task.CompletedTask;
            },
            _ => { });

        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.TrackedFailure));
        Assert.AreEqual(1, coordinator.HeldCredits);

        // Stream drops while Open: held credits reset to 0.
        coordinator.DetachStream();
        Assert.AreEqual(0, coordinator.HeldCredits);

        // Timer fires while detached -> HalfOpen with pending probe.
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
        Assert.AreEqual(0, stream1Credits);

        // New stream attaches -> immediately receives 1 probe credit.
        var stream2ProbeSent = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        coordinator.AttachStreamProbeCallback(
            (credits, _) =>
            {
                stream2ProbeSent.TrySetResult(credits);
                return Task.CompletedTask;
            },
            _ => { });

        int receivedCredits = await stream2ProbeSent.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.AreEqual(1, receivedCredits);
    }

    [TestMethod]
    public async Task Dispose_CancelsReconnectWaitersAndTimerCallbackHandlesFailureSafely()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 1,
            tripThreshold: 1.0,
            restartTimeout: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1));

        var coordinator = new KillSwitchCoordinator(
            $"ks-dispose-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        var callbackInvoked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        coordinator.AttachStreamProbeCallback(
            (_, _) =>
            {
                callbackInvoked.TrySetResult();
                return Task.FromException(new InvalidOperationException("stream dead"));
            },
            _ => { });

        // Trip Open and fire timer with failing callback -> must NOT throw.
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.TrackedFailure));
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        await callbackInvoked.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // Fail probe to re-open, queue reconnect waiter, then dispose.
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-1"));
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("probe-1", ResilienceOutcome.TrackedFailure));
        Task reconnectWait = coordinator.WaitUntilReconnectAllowedAsync();

        coordinator.Dispose();
        coordinator.Dispose(); // Idempotent.

        await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => reconnectWait);
    }

    [TestMethod]
    public void EndpointResilienceRegistry_CreatesIsolatedPerEndpointPipelinesAndDisposesCleanly()
    {
        var timeProvider = new ManualTimeProvider();
        var ksPolicy = CreatePolicy(1, 1.0, TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1));
        var cbPolicy = new CircuitBreakerPolicyDefinition(true, 1, 1.0, TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1), [], []);
        var rlPolicy = new RateLimitPolicyDefinition(true, RateLimitAlgorithm.FixedWindow, 1, TimeSpan.FromSeconds(10), 1, 0);

        var ep1 = new ClientEndpointRegistration(
            "orders",
            1,
            1,
            TimeSpan.FromSeconds(5),
            true,
            3,
            ServiceBroker.Net.Messaging.UnhandledMessagePolicy.MoveToDeadLetter,
            ServiceBroker.Net.Messaging.ExpiredMessagePolicy.MoveToDeadLetter,
            [],
            [],
            RetryPolicyDefinition.Disabled,
            RetryPolicyDefinition.Disabled,
            ksPolicy,
            cbPolicy,
            rlPolicy);

        var ep2 = ep1 with { EndpointName = "payments" };
        var snapshot = new ClientConfigurationSnapshot(
            new ServiceBrokerClientOptions(),
            [ep1, ep2],
            [],
            [],
            []);

        using var registry = new EndpointResilienceRegistry(snapshot, timeProvider, NullLoggerFactory.Instance);
        EndpointResiliencePipeline orders = registry.GetForEndpoint("orders");
        EndpointResiliencePipeline payments = registry.GetForEndpoint("payments");
        EndpointResiliencePipeline missing = registry.GetForEndpoint("unknown");

        Assert.IsNotNull(orders.KillSwitch);
        Assert.IsNotNull(orders.CircuitBreaker);
        Assert.IsNotNull(orders.RateLimiter);
        Assert.AreNotSame(orders.KillSwitch, payments.KillSwitch);
        Assert.AreNotSame(orders.CircuitBreaker, payments.CircuitBreaker);
        Assert.AreNotSame(orders.RateLimiter, payments.RateLimiter);
        Assert.AreSame(EndpointResiliencePipeline.Empty, missing);
    }

    [TestMethod]
    public void AttachStreamProbeCallback_WithDispatchProbeCreditFalse_DoesNotGrantRedundantProbeCredit()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 1,
            tripThreshold: 1.0,
            restartTimeout: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1));

        using var coordinator = new KillSwitchCoordinator(
            $"ks-nodispatch-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        int stream1Credits = 0;
        coordinator.AttachStreamProbeCallback(
            (credits, _) =>
            {
                Interlocked.Add(ref stream1Credits, credits);
                return Task.CompletedTask;
            },
            _ => { });

        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.TrackedFailure));
        coordinator.DetachStream();

        timeProvider.Advance(TimeSpan.FromSeconds(10));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
        Assert.AreEqual(0, stream1Credits);

        // Freshly opened stream already carries InitialCredits >= 1.
        int stream2Credits = 0;
        coordinator.AttachStreamProbeCallback(
            (credits, _) =>
            {
                Interlocked.Add(ref stream2Credits, credits);
                return Task.CompletedTask;
            },
            _ => { },
            dispatchProbeCredit: false);

        Assert.AreEqual(0, stream2Credits);

        // First incoming delivery claims the probe slot; a concurrent extra delivery is held as a straggler.
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-fresh"));
        Assert.IsFalse(coordinator.TryClaimProbeDelivery("straggler-fresh"));
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("straggler-fresh", ResilienceOutcome.Success));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
        Assert.AreEqual(1, coordinator.HeldCredits);

        Assert.AreEqual(2, coordinator.RecordOutcomeAndGetCreditsToGrant("probe-fresh", ResilienceOutcome.Success));
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);
        Assert.AreEqual(0, coordinator.HeldCredits);
    }

    [TestMethod]
    public void NotifyStateChanged_RejectsStaleTransitionVersion_AndPreservesNewerOpenState()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activationThreshold: 1,
            tripThreshold: 1.0,
            restartTimeout: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1));

        using var coordinator = new KillSwitchCoordinator(
            $"ks-ordering-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        var tracker = new EndpointStreamStateTracker();
        tracker.SetInitialState("orders", EndpointStreamState.Connected);

        var observed = new List<KillSwitchState>();
        void OnStateChanged(KillSwitchState state)
        {
            observed.Add(state);
            (EndpointStreamState next, string? label) = state switch
            {
                KillSwitchState.Open => (EndpointStreamState.Paused, "Open"),
                KillSwitchState.HalfOpen => (EndpointStreamState.Paused, "HalfOpen"),
                _ => (EndpointStreamState.Connected, null),
            };
            _ = tracker.TryTransitionActiveStateWithKillSwitch("orders", next, label);
        }

        coordinator.AttachStreamProbeCallback((_, _) => Task.CompletedTask, OnStateChanged);

        // v1: Closed -> Open
        long vInitial = coordinator.StateVersion;
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d1", ResilienceOutcome.TrackedFailure));
        long vOpen1 = coordinator.StateVersion;
        Assert.IsGreaterThan(vInitial, vOpen1);

        // v2: Open -> HalfOpen
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        long vHalfOpen = coordinator.StateVersion;
        Assert.IsGreaterThan(vOpen1, vHalfOpen);

        // v3: HalfOpen -> Closed
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-1"));
        Assert.AreEqual(1, coordinator.RecordOutcomeAndGetCreditsToGrant("probe-1", ResilienceOutcome.Success));
        long vClosed = coordinator.StateVersion;
        Assert.IsGreaterThan(vHalfOpen, vClosed);

        // v4: Closed -> Open
        Assert.AreEqual(0, coordinator.RecordOutcomeAndGetCreditsToGrant("d2", ResilienceOutcome.TrackedFailure));
        long vOpen2 = coordinator.StateVersion;
        Assert.IsGreaterThan(vClosed, vOpen2);
        Assert.AreEqual(KillSwitchState.Open, coordinator.State);
        Assert.AreEqual(EndpointStreamState.Paused, tracker.GetEndpointState("orders"));
        Assert.IsTrue(tracker.TryGetKillSwitchState("orders", out string? ksState) && ksState == "Open");

        int countBeforeReplay = observed.Count;

        // Replay stale vClosed notification (e.g., stalled Thread A waking after Thread B transitioned to Open).
        coordinator.NotifyStateChanged(OnStateChanged, vClosed, KillSwitchState.Closed);

        Assert.HasCount(countBeforeReplay, observed);
        Assert.AreEqual(EndpointStreamState.Paused, tracker.GetEndpointState("orders"));
        Assert.IsTrue(tracker.TryGetKillSwitchState("orders", out string? ksAfterReplay) && ksAfterReplay == "Open");
    }

    [TestMethod]
    public void EndpointStreamStateTracker_TryTransitionActiveStateWithKillSwitch_IsAtomicAndSkipsInactiveStates()
    {
        var tracker = new EndpointStreamStateTracker();
        tracker.SetInitialState("ep", EndpointStreamState.Connected);

        Assert.IsTrue(tracker.TryTransitionActiveStateWithKillSwitch("ep", EndpointStreamState.Paused, "Open"));
        Assert.AreEqual(EndpointStreamState.Paused, tracker.GetEndpointState("ep"));
        Assert.IsTrue(tracker.TryGetKillSwitchState("ep", out string? label) && label == "Open");

        Assert.IsTrue(tracker.TryTransitionActiveStateWithKillSwitch("ep", EndpointStreamState.Paused, "HalfOpen"));
        Assert.AreEqual(EndpointStreamState.Paused, tracker.GetEndpointState("ep"));
        Assert.IsTrue(tracker.TryGetKillSwitchState("ep", out label) && label == "HalfOpen");

        Assert.IsTrue(tracker.TryTransitionActiveStateWithKillSwitch("ep", EndpointStreamState.Connected, null));
        Assert.AreEqual(EndpointStreamState.Connected, tracker.GetEndpointState("ep"));
        Assert.IsFalse(tracker.TryGetKillSwitchState("ep", out _));

        // Inactive states (Reconnecting / Stopped) must never be overwritten or gain a transient "Open" label.
        Assert.AreEqual(EndpointStreamState.Connected, tracker.TransitionState("ep", EndpointStreamState.Reconnecting));
        Assert.IsFalse(tracker.TryTransitionActiveStateWithKillSwitch("ep", EndpointStreamState.Paused, "Open"));
        Assert.AreEqual(EndpointStreamState.Reconnecting, tracker.GetEndpointState("ep"));
        Assert.IsFalse(tracker.TryGetKillSwitchState("ep", out _));

        Assert.AreEqual(EndpointStreamState.Reconnecting, tracker.TransitionState("ep", EndpointStreamState.Stopped));
        Assert.IsFalse(tracker.TryTransitionActiveStateWithKillSwitch("ep", EndpointStreamState.Paused, "Open"));
        Assert.AreEqual(EndpointStreamState.Stopped, tracker.GetEndpointState("ep"));
        Assert.IsFalse(tracker.TryGetKillSwitchState("ep", out _));

        Assert.IsFalse(tracker.TryTransitionActiveStateWithKillSwitch("missing", EndpointStreamState.Paused, "Open"));
    }

    private static KillSwitchPolicyDefinition CreatePolicy(
        int activationThreshold,
        double tripThreshold,
        TimeSpan restartTimeout,
        TimeSpan trackingPeriod) =>
        new(
            isEnabled: true,
            activationThreshold: activationThreshold,
            tripThreshold: tripThreshold,
            restartTimeout: restartTimeout,
            trackingPeriod: trackingPeriod,
            handleRules: [],
            ignoreRules: []);

    private static MeterListener CreateTransitionListener(string endpointName, Action<string> onTransition)
    {
        var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.kill_switch.transitions")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            bool matchesEndpoint = false;
            string? stateValue = null;

            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName
                    && Equals(tag.Value, endpointName))
                {
                    matchesEndpoint = true;
                }
                else if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerResilienceState)
                {
                    stateValue = tag.Value as string;
                }
            }

            if (matchesEndpoint && stateValue is not null)
            {
                onTransition(stateValue);
            }
        });
        listener.Start();
        return listener;
    }
}
