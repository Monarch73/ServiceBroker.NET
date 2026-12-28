using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests validating resilience configuration bounds, defaults, <c>.None()</c> opt-out,
/// shared <see cref="ExceptionFilterMatcher"/> semantics, Tier 1 vs Tier 2 <see cref="CircuitBreakerOpenException"/>
/// retry eligibility, and bounded-cardinality diagnostics.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ResilienceConfigurationValidationTests
{
    [TestMethod]
    public void Defaults_MatchSpecificationConstants()
    {
        Assert.AreEqual(10, ServiceBrokerClientDefaults.DefaultKillSwitchActivationThreshold);
        Assert.AreEqual(0.15, ServiceBrokerClientDefaults.DefaultKillSwitchTripThreshold);
        Assert.AreEqual(TimeSpan.FromMinutes(1), ServiceBrokerClientDefaults.DefaultKillSwitchRestartTimeout);
        Assert.AreEqual(TimeSpan.FromMinutes(1), ServiceBrokerClientDefaults.DefaultKillSwitchTrackingPeriod);

        Assert.AreEqual(5, ServiceBrokerClientDefaults.DefaultCircuitBreakerActiveThreshold);
        Assert.AreEqual(0.15, ServiceBrokerClientDefaults.DefaultCircuitBreakerTripThreshold);
        Assert.AreEqual(TimeSpan.FromMinutes(1), ServiceBrokerClientDefaults.DefaultCircuitBreakerResetInterval);
        Assert.AreEqual(TimeSpan.FromMinutes(1), ServiceBrokerClientDefaults.DefaultCircuitBreakerTrackingPeriod);

        Assert.AreEqual(4, ServiceBrokerClientDefaults.DefaultRateLimitSegmentsPerWindow);

        var ks = new KillSwitchConfigurator().Build();
        Assert.IsTrue(ks.IsEnabled);
        Assert.AreEqual(10, ks.ActivationThreshold);
        Assert.AreEqual(0.15, ks.TripThreshold);
        Assert.AreEqual(TimeSpan.FromMinutes(1), ks.RestartTimeout);
        Assert.AreEqual(TimeSpan.FromMinutes(1), ks.TrackingPeriod);

        var cb = new CircuitBreakerConfigurator().Build();
        Assert.IsTrue(cb.IsEnabled);
        Assert.AreEqual(5, cb.ActiveThreshold);
        Assert.AreEqual(0.15, cb.TripThreshold);
        Assert.AreEqual(TimeSpan.FromMinutes(1), cb.ResetInterval);
        Assert.AreEqual(TimeSpan.FromMinutes(1), cb.TrackingPeriod);
    }

    [TestMethod]
    public void KillSwitchConfigurator_InvalidBounds_ThrowConfigurationException()
    {
        var ks = new KillSwitchConfigurator();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetActivationThreshold(0));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetActivationThreshold(-5));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTripThreshold(0.0));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTripThreshold(-0.1));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTripThreshold(1.01));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTripThreshold(double.NaN));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTripThreshold(double.PositiveInfinity));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTripThreshold(double.NegativeInfinity));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetRestartTimeout(TimeSpan.Zero));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetRestartTimeout(TimeSpan.FromSeconds(-1)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTrackingPeriod(TimeSpan.Zero));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ks.SetTrackingPeriod(TimeSpan.FromSeconds(-1)));

        var root = new ServiceBrokerClientConfigurator();
        Assert.ThrowsExactly<ArgumentNullException>(() => root.UseKillSwitch(null!));
        var ep = new ReceiveEndpointConfigurator("orders", static _ => { });
        Assert.ThrowsExactly<ArgumentNullException>(() => ep.UseKillSwitch(null!));
    }

    [TestMethod]
    public void CircuitBreakerConfigurator_InvalidBounds_ThrowConfigurationException()
    {
        var cb = new CircuitBreakerConfigurator();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.ActiveThreshold = 0);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.ActiveThreshold = -1);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TripThreshold = 0.0);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TripThreshold = -0.5);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TripThreshold = 1.5);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TripThreshold = double.NaN);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TripThreshold = double.PositiveInfinity);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TripThreshold = double.NegativeInfinity);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.ResetInterval = TimeSpan.Zero);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.ResetInterval = TimeSpan.FromSeconds(-1));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TrackingPeriod = TimeSpan.Zero);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => cb.TrackingPeriod = TimeSpan.FromSeconds(-1));

        var root = new ServiceBrokerClientConfigurator();
        Assert.ThrowsExactly<ArgumentNullException>(() => root.UseCircuitBreaker(null!));
        var ep = new ReceiveEndpointConfigurator("orders", static _ => { });
        Assert.ThrowsExactly<ArgumentNullException>(() => ep.UseCircuitBreaker(null!));
    }

    [TestMethod]
    public void RateLimitConfigurator_InvalidBounds_ThrowConfigurationException()
    {
        var rl = new RateLimitConfigurator();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.FixedWindow(0, TimeSpan.FromSeconds(1)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.FixedWindow(10, TimeSpan.Zero));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.FixedWindow(10, TimeSpan.FromSeconds(-1)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.SlidingWindow(0, TimeSpan.FromSeconds(1)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.SlidingWindow(10, TimeSpan.Zero));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.SlidingWindow(10, TimeSpan.FromSeconds(1), segmentsPerWindow: 0));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.TokenBucket(0, 1, TimeSpan.FromSeconds(1)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.TokenBucket(10, 0, TimeSpan.FromSeconds(1)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.TokenBucket(10, 1, TimeSpan.Zero));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => rl.TokenBucket(10, 1, TimeSpan.FromSeconds(-1)));

        var root = new ServiceBrokerClientConfigurator();
        Assert.ThrowsExactly<ArgumentNullException>(() => root.UseRateLimit(null!));
        var ep = new ReceiveEndpointConfigurator("orders", static _ => { });
        Assert.ThrowsExactly<ArgumentNullException>(() => ep.UseRateLimit(null!));
    }

    [TestMethod]
    public void None_OptOut_OverridesGlobalResiliencePoliciesToNull()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerClient(static cfg =>
        {
            cfg.UseBrokerService(static o => o.ServiceAddress = new Uri("http://localhost:5001"));
            cfg.UseKillSwitch(static k => k.SetActivationThreshold(5));
            cfg.UseCircuitBreaker(static cb => cb.ActiveThreshold = 4);
            cfg.UseRateLimit(10, TimeSpan.FromSeconds(5));

            cfg.ReceiveEndpoint("enabled-ep", static ep => ep.ConfigureConsumer<ResilienceNoOpConsumer>());
            cfg.ReceiveEndpoint("optout-ep", static ep =>
            {
                ep.ConfigureConsumer<ResilienceNoOpConsumer>();
                ep.UseKillSwitch(static k => k.None());
                ep.UseCircuitBreaker(static cb => cb.None());
                ep.UseRateLimit(static rl => rl.None());
            });
        });

        using ServiceProvider provider = services.BuildServiceProvider();
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();

        ClientEndpointRegistration enabled = snapshot.Endpoints.Single(static e => e.EndpointName == "enabled-ep");
        Assert.IsNotNull(enabled.KillSwitchPolicy);
        Assert.IsNotNull(enabled.CircuitBreakerPolicy);
        Assert.IsNotNull(enabled.RateLimitPolicy);
        Assert.AreEqual(RateLimitAlgorithm.SlidingWindow, enabled.RateLimitPolicy.Algorithm);
        Assert.AreEqual(4, enabled.RateLimitPolicy.SegmentsPerWindow);
        Assert.AreEqual(10, enabled.RateLimitPolicy.PermitLimit);

        ClientEndpointRegistration optOut = snapshot.Endpoints.Single(static e => e.EndpointName == "optout-ep");
        Assert.IsNull(optOut.KillSwitchPolicy);
        Assert.IsNull(optOut.CircuitBreakerPolicy);
        Assert.IsNull(optOut.RateLimitPolicy);
    }

    [TestMethod]
    public void ExceptionFilterMatcher_IgnorePrecedesHandleAndExcludesFatalOrSerializationErrors()
    {
        var ks = new KillSwitchConfigurator();
        ks.Handle<InvalidOperationException>(static ex => ex.Message.Contains("transient", StringComparison.Ordinal));
        ks.Ignore<InvalidOperationException>(static ex => ex.Message.Contains("fatal", StringComparison.Ordinal));
        KillSwitchPolicyDefinition policy = ks.Build();

        Assert.IsTrue(policy.ShouldTrackFailure(new InvalidOperationException("transient timeout")));
        Assert.IsFalse(policy.ShouldTrackFailure(new InvalidOperationException("transient fatal error")));
        Assert.IsFalse(policy.ShouldTrackFailure(new ArgumentException("not handled")));
        Assert.IsFalse(policy.ShouldTrackFailure((OutOfMemoryException)RuntimeHelpers.GetUninitializedObject(typeof(OutOfMemoryException))));
        Assert.IsFalse(policy.ShouldTrackFailure(new MessageSerializationException("bad payload")));

        var cb = new CircuitBreakerConfigurator();
        cb.Handle<Exception>();
        cb.Ignore<ArgumentException>();
        CircuitBreakerPolicyDefinition cbPolicy = cb.Build();

        Assert.IsTrue(cbPolicy.ShouldTrackFailure(new InvalidOperationException("boom")));
        Assert.IsFalse(cbPolicy.ShouldTrackFailure(new ArgumentException("ignored")));
    }

    [TestMethod]
    public void RetryPolicies_CircuitBreakerOpenException_SkippedByTier1AcceptedByTier2()
    {
        var cbOpen = new CircuitBreakerOpenException("orders", TimeSpan.FromSeconds(15));

        var tier1DefaultCfg = new RetryConfigurator();
        tier1DefaultCfg.Immediate(3);
        RetryPolicyDefinition tier1Default = tier1DefaultCfg.Build();
        Assert.IsFalse(tier1Default.ShouldRetry(cbOpen));
        Assert.IsTrue(tier1Default.ShouldRetry(new InvalidOperationException("boom")));

        var tier1BaseHandleCfg = new RetryConfigurator();
        tier1BaseHandleCfg.Immediate(3).Handle<ServiceBrokerException>();
        RetryPolicyDefinition tier1BaseHandle = tier1BaseHandleCfg.Build();
        Assert.IsFalse(tier1BaseHandle.ShouldRetry(cbOpen));

        var tier1ExplicitHandleCfg = new RetryConfigurator();
        tier1ExplicitHandleCfg.Immediate(3)
            .Handle<CircuitBreakerOpenException>(static ex => ex.RetryAfter < TimeSpan.FromSeconds(30));
        RetryPolicyDefinition tier1ExplicitHandle = tier1ExplicitHandleCfg.Build();
        Assert.IsTrue(tier1ExplicitHandle.ShouldRetry(cbOpen));
        Assert.IsFalse(tier1ExplicitHandle.ShouldRetry(new CircuitBreakerOpenException("orders", TimeSpan.FromSeconds(60))));

        var tier1IgnoreWinsCfg = new RetryConfigurator();
        tier1IgnoreWinsCfg.Immediate(3)
            .Handle<CircuitBreakerOpenException>()
            .Ignore<CircuitBreakerOpenException>();
        RetryPolicyDefinition tier1IgnoreWins = tier1IgnoreWinsCfg.Build();
        Assert.IsFalse(tier1IgnoreWins.ShouldRetry(cbOpen));

        var tier2Cfg = new DelayedRedeliveryConfigurator();
        tier2Cfg.Intervals(TimeSpan.FromSeconds(5));
        RetryPolicyDefinition tier2Default = tier2Cfg.Build();
        Assert.IsTrue(tier2Default.ShouldRetry(cbOpen));

        var tier2IgnoreCfg = new DelayedRedeliveryConfigurator();
        tier2IgnoreCfg.Intervals(TimeSpan.FromSeconds(5)).Ignore<CircuitBreakerOpenException>();
        Assert.IsFalse(tier2IgnoreCfg.Build().ShouldRetry(cbOpen));
    }

    [TestMethod]
    public void CircuitBreakerOpenException_ValidatesAndClampsRetryAfter()
    {
        Assert.ThrowsExactly<ArgumentNullException>(() => new CircuitBreakerOpenException(null!, TimeSpan.FromSeconds(1)));
        Assert.ThrowsExactly<ArgumentException>(() => new CircuitBreakerOpenException(" ", TimeSpan.FromSeconds(1)));

        var clamped = new CircuitBreakerOpenException("orders", TimeSpan.FromSeconds(-5));
        Assert.AreEqual("orders", clamped.EndpointName);
        Assert.AreEqual(TimeSpan.Zero, clamped.RetryAfter);

        var custom = new CircuitBreakerOpenException("orders", TimeSpan.FromSeconds(12), "custom breaker message");
        Assert.AreEqual("custom breaker message", custom.Message);
        Assert.AreEqual(TimeSpan.FromSeconds(12), custom.RetryAfter);
    }

    [TestMethod]
    public void DiagnosticsAndMetrics_RecordResilienceEventsWithBoundedTags()
    {
        string endpointName = $"orders-resilience-{Guid.NewGuid():N}";
        var recorded = new ConcurrentBag<(string InstrumentName, object Value, KeyValuePair<string, object?>[] Tags)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName)
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
            recorded.Add((inst.Name, val, tags.ToArray())));
        listener.SetMeasurementEventCallback<double>((inst, val, tags, _) =>
            recorded.Add((inst.Name, val, tags.ToArray())));
        listener.Start();

        ServiceBrokerMetrics.RecordKillSwitchStateTransition(endpointName, ServiceBrokerDiagnostics.ResilienceStates.Open);
        ServiceBrokerMetrics.RecordCircuitBreakerStateTransition(endpointName, ServiceBrokerDiagnostics.ResilienceStates.HalfOpen);
        ServiceBrokerMetrics.RecordCircuitBreakerRejected(endpointName);
        ServiceBrokerMetrics.RecordRateLimitWait(endpointName, 42.5);

        Assert.IsTrue(recorded.Any(r =>
            r.InstrumentName == "servicebroker.kill_switch.transitions"
            && r.Tags.Any(t => t.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName && (string?)t.Value == endpointName)
            && r.Tags.Any(static t => t.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerResilienceState && (string?)t.Value == "open")));
        Assert.IsTrue(recorded.Any(r =>
            r.InstrumentName == "servicebroker.circuit_breaker.transitions"
            && r.Tags.Any(t => t.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName && (string?)t.Value == endpointName)
            && r.Tags.Any(static t => t.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerResilienceState && (string?)t.Value == "half_open")));
        Assert.IsTrue(recorded.Any(r =>
            r.InstrumentName == "servicebroker.circuit_breaker.rejected"
            && r.Tags.Any(t => t.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName && (string?)t.Value == endpointName)));
        Assert.IsTrue(recorded.Any(r =>
            r.InstrumentName == "servicebroker.rate_limit.wait.duration"
            && r.Tags.Any(t => t.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName && (string?)t.Value == endpointName)
            && r.Value is double d && Math.Abs(d - 42.5) < 0.001));
    }

    private sealed class ResilienceNoOpMessage;

    private sealed class ResilienceNoOpConsumer : IConsumer<ResilienceNoOpMessage>
    {
        public Task ConsumeAsync(ConsumeContext<ResilienceNoOpMessage> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }
}
