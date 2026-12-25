using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Deterministic virtual-time unit tests for <see cref="CircuitBreakerGate"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class CircuitBreakerGateTests
{
    private static readonly string[] ExpectedHalfOpenTransitions =
    [
        ServiceBrokerDiagnostics.ResilienceStates.Open,
        ServiceBrokerDiagnostics.ResilienceStates.HalfOpen,
        ServiceBrokerDiagnostics.ResilienceStates.Open,
        ServiceBrokerDiagnostics.ResilienceStates.HalfOpen,
        ServiceBrokerDiagnostics.ResilienceStates.Closed,
    ];

    [TestMethod]
    public async Task ExecuteAsync_RespectsActiveThresholdAndExactTripThreshold()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activeThreshold: 4,
            tripThreshold: 0.5,
            resetInterval: TimeSpan.FromSeconds(30),
            trackingPeriod: TimeSpan.FromMinutes(1));
        var gate = new CircuitBreakerGate(
            $"cb-thresh-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<CircuitBreakerGate>.Instance);

        // Below ActiveThreshold: even 100% failure does not trip.
        await FailAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);

        // Reach ActiveThreshold=4 with 1 failure / 4 total = 25% (< 50%): stays Closed.
        await SucceedAsync(gate);
        await SucceedAsync(gate);
        await SucceedAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);

        // Next failure: 2 / 5 = 40% (< 50%) -> stays Closed.
        await FailAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);

        // Next failure: 3 / 6 = 50% (>= 50%) -> trips Open!
        await FailAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);
        Assert.IsTrue(gate.IsCurrentlyOpen());
    }

    [TestMethod]
    public async Task ExecuteAsync_EvictsOutcomesOutsideTrackingPeriod()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activeThreshold: 3,
            tripThreshold: 0.5,
            resetInterval: TimeSpan.FromSeconds(30),
            trackingPeriod: TimeSpan.FromSeconds(10));
        var gate = new CircuitBreakerGate(
            $"cb-evict-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<CircuitBreakerGate>.Instance);

        await FailAsync(gate);
        await FailAsync(gate);

        // Advance past tracking period so the two failures expire.
        timeProvider.Advance(TimeSpan.FromSeconds(10));

        await SucceedAsync(gate);
        await SucceedAsync(gate);
        await SucceedAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);
    }

    [TestMethod]
    public async Task Open_FastFailsWithRetryAfterAndIsCurrentlyOpenIsNonConsuming()
    {
        string endpointName = $"cb-open-{Guid.NewGuid():N}";
        int rejectedCount = 0;

        using var listener = CreateListener(
            endpointName,
            onTransition: null,
            onRejected: () => Interlocked.Increment(ref rejectedCount));

        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activeThreshold: 1,
            tripThreshold: 1.0,
            resetInterval: TimeSpan.FromSeconds(30),
            trackingPeriod: TimeSpan.FromMinutes(1));
        var gate = new CircuitBreakerGate(
            endpointName,
            policy,
            timeProvider,
            NullLogger<CircuitBreakerGate>.Instance);

        await FailAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);

        timeProvider.Advance(TimeSpan.FromSeconds(12));
        Assert.IsTrue(gate.IsCurrentlyOpen());

        CircuitBreakerOpenException ex = await Assert.ThrowsExactlyAsync<CircuitBreakerOpenException>(
            () => gate.ExecuteAsync(0, static (_, _) => Task.CompletedTask));
        Assert.AreEqual(endpointName, ex.EndpointName);
        Assert.AreEqual(TimeSpan.FromSeconds(18), ex.RetryAfter);
        Assert.AreEqual(1, rejectedCount);

        // Advance past reset interval: IsCurrentlyOpen() peeks false WITHOUT transitioning state.
        timeProvider.Advance(TimeSpan.FromSeconds(18));
        Assert.IsFalse(gate.IsCurrentlyOpen());
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);
    }

    [TestMethod]
    public async Task HalfOpen_AllowsSingleProbeAndHandlesSuccessFailureAndIgnoredOutcomes()
    {
        string endpointName = $"cb-halfopen-{Guid.NewGuid():N}";
        var transitions = new List<string>();
        var sync = new Lock();

        using var listener = CreateListener(
            endpointName,
            onTransition: state =>
            {
                lock (sync)
                {
                    transitions.Add(state);
                }
            },
            onRejected: null);

        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activeThreshold: 1,
            tripThreshold: 1.0,
            resetInterval: TimeSpan.FromSeconds(20),
            trackingPeriod: TimeSpan.FromMinutes(1),
            ignoreRules: [new ExceptionFilterRule(typeof(ArgumentException), null)]);
        var gate = new CircuitBreakerGate(
            endpointName,
            policy,
            timeProvider,
            NullLogger<CircuitBreakerGate>.Instance);

        // Trip Open.
        await FailAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);

        // Advance to HalfOpen; hold probe in flight.
        timeProvider.Advance(TimeSpan.FromSeconds(20));
        var probeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var probeRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Task firstProbe = gate.ExecuteAsync(0, async (_, _) =>
        {
            probeEntered.SetResult();
            await probeRelease.Task.ConfigureAwait(false);
            throw new ArgumentException("ignored");
        });

        await probeEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.AreEqual(CircuitBreakerState.HalfOpen, gate.State);
        Assert.IsTrue(gate.IsCurrentlyOpen());

        // Concurrent caller fast-fails while probe is in flight.
        await Assert.ThrowsExactlyAsync<CircuitBreakerOpenException>(
            () => gate.ExecuteAsync(0, static (_, _) => Task.CompletedTask));

        // Ignored probe exception leaves breaker HalfOpen and releases probe slot.
        probeRelease.SetResult();
        await Assert.ThrowsExactlyAsync<ArgumentException>(() => firstProbe);
        Assert.AreEqual(CircuitBreakerState.HalfOpen, gate.State);
        Assert.IsFalse(gate.IsCurrentlyOpen());

        // Next probe throws tracked failure -> re-opens.
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => gate.ExecuteAsync(0, static (_, _) => Task.FromException(new InvalidOperationException("boom"))));
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);

        // Advance again and succeed probe -> closes.
        timeProvider.Advance(TimeSpan.FromSeconds(20));
        await SucceedAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);
        Assert.IsFalse(gate.IsCurrentlyOpen());

        CollectionAssert.AreEqual(ExpectedHalfOpenTransitions, transitions);
    }

    [TestMethod]
    public async Task ExecuteAsync_HandleAndIgnoreRules_IgnoreTakesPrecedence()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activeThreshold: 1,
            tripThreshold: 1.0,
            resetInterval: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1),
            handleRules: [new ExceptionFilterRule(typeof(InvalidOperationException), null)],
            ignoreRules: [new ExceptionFilterRule(typeof(ObjectDisposedException), null)]);
        var gate = new CircuitBreakerGate(
            $"cb-filter-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<CircuitBreakerGate>.Instance);

        // Ignored subtype of InvalidOperationException must not trip.
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(
            () => gate.ExecuteAsync(0, static (_, _) => Task.FromException(new ObjectDisposedException("x"))));
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);

        // Non-handled exception must not trip.
        await Assert.ThrowsExactlyAsync<ArgumentException>(
            () => gate.ExecuteAsync(0, static (_, _) => Task.FromException(new ArgumentException("y"))));
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);

        // Handled exception trips Open.
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => gate.ExecuteAsync(0, static (_, _) => Task.FromException(new InvalidOperationException("z"))));
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);
    }

    [TestMethod]
    public async Task ExecuteAsync_CallerCancellation_IsIgnoredAndReleasesHalfOpenProbeSlot()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activeThreshold: 1,
            tripThreshold: 1.0,
            resetInterval: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1));
        var gate = new CircuitBreakerGate(
            $"cb-cancel-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<CircuitBreakerGate>.Instance);

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => gate.ExecuteAsync(0, static (_, ct) => Task.FromException(new OperationCanceledException(ct)), cts.Token));
        Assert.AreEqual(CircuitBreakerState.Closed, gate.State);

        await FailAsync(gate);
        timeProvider.Advance(TimeSpan.FromSeconds(10));

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => gate.ExecuteAsync(0, static (_, ct) => Task.FromException(new OperationCanceledException(ct)), cts.Token));
        Assert.AreEqual(CircuitBreakerState.HalfOpen, gate.State);
        Assert.IsFalse(gate.IsCurrentlyOpen());
    }

    [TestMethod]
    public async Task ExecuteAsync_StragglerFromClosed_DoesNotCorruptHalfOpenOrOpen()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = CreatePolicy(
            activeThreshold: 1,
            tripThreshold: 1.0,
            resetInterval: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1));
        var gate = new CircuitBreakerGate(
            $"cb-straggler-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<CircuitBreakerGate>.Instance);

        var stragglerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stragglerRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Task straggler = gate.ExecuteAsync(0, async (_, _) =>
        {
            stragglerEntered.SetResult();
            await stragglerRelease.Task.ConfigureAwait(false);
        });
        await stragglerEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // Another call trips breaker Open while straggler is still running.
        await FailAsync(gate);
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);

        // Straggler completes successfully while breaker is Open; state must remain Open.
        stragglerRelease.SetResult();
        await straggler.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.AreEqual(CircuitBreakerState.Open, gate.State);
    }

    private static CircuitBreakerPolicyDefinition CreatePolicy(
        int activeThreshold,
        double tripThreshold,
        TimeSpan resetInterval,
        TimeSpan trackingPeriod,
        IReadOnlyList<ExceptionFilterRule>? handleRules = null,
        IReadOnlyList<ExceptionFilterRule>? ignoreRules = null) =>
        new(
            isEnabled: true,
            activeThreshold: activeThreshold,
            tripThreshold: tripThreshold,
            resetInterval: resetInterval,
            trackingPeriod: trackingPeriod,
            handleRules: handleRules ?? [],
            ignoreRules: ignoreRules ?? []);

    private static Task SucceedAsync(CircuitBreakerGate gate) =>
        gate.ExecuteAsync(0, static (_, _) => Task.CompletedTask);

    private static async Task FailAsync(CircuitBreakerGate gate) =>
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => gate.ExecuteAsync(0, static (_, _) => Task.FromException(new InvalidOperationException("fail"))));

    private static MeterListener CreateListener(
        string endpointName,
        Action<string>? onTransition,
        Action? onRejected)
    {
        var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name != ServiceBrokerMetrics.MeterName)
            {
                return;
            }

            if ((onTransition is not null && instrument.Name == "servicebroker.circuit_breaker.transitions")
                || (onRejected is not null && instrument.Name == "servicebroker.circuit_breaker.rejected"))
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, _, tags, _) =>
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

            if (!matchesEndpoint)
            {
                return;
            }

            if (instrument.Name == "servicebroker.circuit_breaker.transitions" && stateValue is not null)
            {
                onTransition?.Invoke(stateValue);
            }
            else if (instrument.Name == "servicebroker.circuit_breaker.rejected")
            {
                onRejected?.Invoke();
            }
        });
        listener.Start();
        return listener;
    }
}
