using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Wave 3 integration tests verifying runtime resilience pipeline wiring, credit flow suspension,
/// <see cref="ServiceBrokerClientHealthCheck"/> <c>Paused</c>/<c>Degraded</c> reporting,
/// <c>servicebroker.grpc.streams.active</c> safety, lease heartbeating, graceful shutdown,
/// per-endpoint isolation, and startup warning <c>EventId 5009</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ResilienceRuntimeIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task KillSwitch_TripsAtThreshold_SuspendsCredits_ReportsPausedDegraded_KeepsActiveStreamsAt1_AndDrainsBacklogOnRecovery()
    {
        string endpointName = $"ks-rt-{Guid.NewGuid():N}";
        var timeProvider = new ManualTimeProvider();
        var state = new ScriptedFailureState(failCount: 3);
        var stream = new CreditTrackingConsumeStream(initialCredits: 1);
        var transport = new SingleEndpointTransport(stream);

        long activeStreams = 0;
        using var meterListener = CreateActiveStreamsListener(endpointName, delta => Interlocked.Add(ref activeStreams, delta));

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton(state);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts =>
            {
                opts.ServiceAddress = new Uri("http://localhost:5099");
                opts.ApplicationName = "ks-runtime-test";
            });
            cfg.ReceiveEndpoint(endpointName, ep =>
            {
                ep.ConcurrencyLimit = 1;
                ep.UseKillSwitch(ks => ks
                    .SetActivationThreshold(2)
                    .SetTripThreshold(0.5)
                    .SetRestartTimeout(TimeSpan.FromSeconds(15))
                    .SetTrackingPeriod(TimeSpan.FromMinutes(1)));
                ep.ConfigureConsumer<ScriptedFailureConsumer>();
            });
        });
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hostedService = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();
        var healthCheck = new ServiceBrokerClientHealthCheck(
            provider.GetRequiredService<ClientConfigurationSnapshot>(),
            provider.GetRequiredService<IEndpointStreamStateProvider>());
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var registry = provider.GetRequiredService<MessageTypeRegistry>();

        await hostedService.StartAsync(TestContext.CancellationToken);
        try
        {
            Assert.AreEqual(1, Volatile.Read(ref activeStreams));
            Assert.AreEqual(HealthStatus.Healthy, (await healthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken)).Status);

            // Enqueue 4 messages; first 2 fail and trip the kill switch.
            stream.Enqueue(CreateDelivery("d1", new WorkItem("m1"), registry, serializer, timeProvider));
            stream.Enqueue(CreateDelivery("d2", new WorkItem("m2"), registry, serializer, timeProvider));
            stream.Enqueue(CreateDelivery("d3", new WorkItem("m3"), registry, serializer, timeProvider));
            stream.Enqueue(CreateDelivery("d4", new WorkItem("m4"), registry, serializer, timeProvider));

            await stream.WaitForSettlementCountAsync(2, TestContext.CancellationToken);

            // Wait for Paused state transition (occurs right after settlement inside coordinator).
            await WaitUntilAsync(
                () => provider.GetRequiredService<IEndpointStreamStateProvider>().GetEndpointState(endpointName) == EndpointStreamState.Paused,
                "Kill switch did not transition endpoint to Paused.");

            // d1 (1/1 < ActivationThreshold=2) replenished 1 credit pulling d2; d2 tripped Open and withheld credits.
            // d3 and d4 remain untouched (zero extra DLQs).
            Assert.AreEqual(1, stream.TotalGrantedCredits);
            Assert.AreEqual(2, stream.DeadLetterCount);
            Assert.AreEqual(2, stream.QueuedCount);
            Assert.AreEqual(1, Volatile.Read(ref activeStreams), "Paused transition must not decrement servicebroker.grpc.streams.active.");

            HealthCheckResult pausedHealth = await healthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
            Assert.AreEqual(HealthStatus.Degraded, pausedHealth.Status);
            Assert.AreEqual("Paused", pausedHealth.Data[$"endpoint:{endpointName}"]);
            Assert.AreEqual("Open", pausedHealth.Data[$"endpoint:{endpointName}:killSwitch"]);

            // Advance RestartTimeout -> HalfOpen, 1 probe credit granted.
            await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(15), cancellationToken: TestContext.CancellationToken);
            timeProvider.Advance(TimeSpan.FromSeconds(15));

            await WaitUntilAsync(
                () => provider.GetRequiredService<IEndpointStreamStateProvider>().TryGetKillSwitchState(endpointName, out string? ks)
                    && ks == "HalfOpen",
                "Kill switch did not report HalfOpen.");
            Assert.AreEqual(1, Volatile.Read(ref activeStreams));
            Assert.AreEqual(2, stream.TotalGrantedCredits);

            // Probe d3 fails (3rd failure) -> re-opens, zero extra credits granted, d4 still untouched.
            await stream.WaitForSettlementCountAsync(3, TestContext.CancellationToken);
            await WaitUntilAsync(
                () => provider.GetRequiredService<IEndpointStreamStateProvider>().TryGetKillSwitchState(endpointName, out string? ks)
                    && ks == "Open",
                "Kill switch did not return to Open after failed probe.");
            Assert.AreEqual(2, stream.TotalGrantedCredits);
            Assert.AreEqual(3, stream.DeadLetterCount);
            Assert.AreEqual(1, stream.QueuedCount);

            // Enqueue 2 more messages (backlog of 3: d4, d5, d6). Subsequent deliveries now succeed.
            stream.Enqueue(CreateDelivery("d5", new WorkItem("m5"), registry, serializer, timeProvider));
            stream.Enqueue(CreateDelivery("d6", new WorkItem("m6"), registry, serializer, timeProvider));

            await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(15), cancellationToken: TestContext.CancellationToken);
            timeProvider.Advance(TimeSpan.FromSeconds(15));

            // Probe d4 succeeds -> closes kill switch, restores held credits, drains d5 & d6.
            await stream.WaitForSettlementCountAsync(6, TestContext.CancellationToken);
            await WaitUntilAsync(
                () => provider.GetRequiredService<IEndpointStreamStateProvider>().GetEndpointState(endpointName) == EndpointStreamState.Connected,
                "Kill switch did not restore endpoint to Connected after recovery.");

            Assert.AreEqual(3, stream.AckCount);
            Assert.AreEqual(3, stream.DeadLetterCount);
            Assert.AreEqual(0, stream.QueuedCount);
            Assert.AreEqual(1, Volatile.Read(ref activeStreams));

            HealthCheckResult recoveredHealth = await healthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
            Assert.AreEqual(HealthStatus.Healthy, recoveredHealth.Status);
            Assert.IsFalse(recoveredHealth.Data.ContainsKey($"endpoint:{endpointName}:killSwitch"));
        }
        finally
        {
            await hostedService.StopAsync(TestContext.CancellationToken);
        }

        Assert.AreEqual(0, Volatile.Read(ref activeStreams));
    }

    [TestMethod]
    public async Task KillSwitch_ReconnectAfterOpen_DoesNotGrantRedundantCreditOnTopOfInitialCredits()
    {
        string endpointName = $"ks-reconnect-credits-{Guid.NewGuid():N}";
        var timeProvider = new ManualTimeProvider();
        var state = new ScriptedFailureState(failCount: 2);
        var stream1 = new CreditTrackingConsumeStream(initialCredits: 2);
        var stream2 = new CreditTrackingConsumeStream(initialCredits: 2);
        var transport = new SequencedEndpointTransport([stream1, stream2]);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton(state);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts =>
            {
                opts.ServiceAddress = new Uri("http://localhost:5099");
                opts.ApplicationName = "ks-reconnect-credits-test";
            });
            cfg.ReceiveEndpoint(endpointName, ep =>
            {
                ep.ConcurrencyLimit = 2;
                ep.UseKillSwitch(ks => ks
                    .SetActivationThreshold(2)
                    .SetTripThreshold(0.5)
                    .SetRestartTimeout(TimeSpan.FromSeconds(15))
                    .SetTrackingPeriod(TimeSpan.FromMinutes(1)));
                ep.ConfigureConsumer<ScriptedFailureConsumer>();
            });
        });
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hostedService = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var registry = provider.GetRequiredService<MessageTypeRegistry>();
        IEndpointStreamStateProvider stateProvider = provider.GetRequiredService<IEndpointStreamStateProvider>();

        await hostedService.StartAsync(TestContext.CancellationToken);
        try
        {
            // Trip kill switch Open on stream 1.
            stream1.Enqueue(CreateDelivery("r1", new WorkItem("m1"), registry, serializer, timeProvider));
            stream1.Enqueue(CreateDelivery("r2", new WorkItem("m2"), registry, serializer, timeProvider));
            await stream1.WaitForSettlementCountAsync(2, TestContext.CancellationToken);
            await WaitUntilAsync(
                () => stateProvider.GetEndpointState(endpointName) == EndpointStreamState.Paused,
                "Kill switch did not trip Open on stream 1.");

            // Drop stream 1 while Open; worker enters Reconnecting and waits for RestartTimeout.
            stream1.CompleteServerEvents();
            KillSwitchCoordinator killSwitch = provider.GetRequiredService<EndpointResilienceRegistry>()
                .GetForEndpoint(endpointName).KillSwitch!;
            await WaitUntilAsync(
                () => stateProvider.GetEndpointState(endpointName) == EndpointStreamState.Reconnecting
                    && killSwitch.ReconnectWaiterCount > 0,
                "Endpoint did not enter WaitUntilReconnectAllowedAsync after stream 1 closed.");

            // Advance RestartTimeout -> HalfOpen, worker opens stream 2 with InitialCredits = 2.
            timeProvider.Advance(TimeSpan.FromSeconds(15));

            await WaitUntilAsync(
                () => transport.OpenStreamCount == 2
                    && stateProvider.GetEndpointState(endpointName) == EndpointStreamState.Paused
                    && stateProvider.TryGetKillSwitchState(endpointName, out string? ks)
                    && ks == "HalfOpen",
                "Worker did not reconnect into HalfOpen/Paused state on stream 2.");

            // No redundant GrantCreditsAsync(1) should have been emitted on top of stream 2's InitialCredits.
            Assert.AreEqual(0, stream2.TotalGrantedCredits);

            // Enqueue 3 messages: only InitialCredits (2) may be dispatched; 3rd remains queued until settlement.
            stream2.Enqueue(CreateDelivery("r3", new WorkItem("m3"), registry, serializer, timeProvider));
            stream2.Enqueue(CreateDelivery("r4", new WorkItem("m4"), registry, serializer, timeProvider));
            stream2.Enqueue(CreateDelivery("r5", new WorkItem("m5"), registry, serializer, timeProvider));

            await stream2.WaitForSettlementCountAsync(3, TestContext.CancellationToken);
            await WaitUntilAsync(
                () => stateProvider.GetEndpointState(endpointName) == EndpointStreamState.Connected,
                "Kill switch did not return to Connected after probe succeeded on stream 2.");

            Assert.AreEqual(3, stream2.AckCount);
            Assert.AreEqual(0, stream2.QueuedCount);
            // Total granted credits must equal only the credits replenished after settlement (never +1 extra on attach).
            Assert.IsLessThanOrEqualTo(3, stream2.TotalGrantedCredits);
        }
        finally
        {
            await hostedService.StopAsync(TestContext.CancellationToken);
        }
    }

    [TestMethod]
    public async Task CircuitBreaker_SkipsImmediateRetry_HandsOffToDelayedRedelivery_AndHarnessObservesFault()
    {
        var timeProvider = new ManualTimeProvider();
        var state = new CircuitBreakerConsumerState(failCount: 2);

        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddServiceBrokerTestHarness(
            cfg => cfg.ReceiveEndpoint("cb-orders", ep =>
            {
                ep.ConcurrencyLimit = 1;
                ep.UseImmediateRetry(r => r.Immediate(2));
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(7), TimeSpan.FromSeconds(23)));
                ep.UseCircuitBreaker(cb =>
                {
                    cb.ActiveThreshold = 2;
                    cb.TripThreshold = 0.5;
                    cb.ResetInterval = TimeSpan.FromSeconds(20);
                    cb.TrackingPeriod = TimeSpan.FromMinutes(1);
                });
                ep.ConfigureConsumer<CircuitBreakerTestConsumer>();
            }),
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromSeconds(2);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("cb-orders", TestContext.CancellationToken);

            // First message fails twice inside immediate retry (2 failures >= ActiveThreshold=2) -> opens CircuitBreaker!
            // Third attempt hits CircuitBreakerOpenException, skips immediate retry, and defers via Tier 2 DelayedRedelivery.
            await endpoint.SendAsync(new WorkItem("trip-and-recover"), TestContext.CancellationToken);

            // Wait for Tier 2 delayed redelivery timer (7s) scheduled by CircuitBreakerOpenException handoff.
            await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(7), cancellationToken: TestContext.CancellationToken);

            // Exactly 2 real consumer invocations occurred before CB opened (3rd attempt fast-failed with CircuitBreakerOpenException).
            Assert.AreEqual(2, state.InvocationCount);
            Assert.AreEqual(0, harness.DeadLettered.Count);

            // HarnessConsumeObserverFilter must have observed CircuitBreakerOpenException in harness.Faulted.
            bool sawCircuitBreakerFault = await harness.Faulted.AnyAsync(
                fault => fault.Exception is CircuitBreakerOpenException cbEx
                    && string.Equals(cbEx.EndpointName, "cb-orders", StringComparison.OrdinalIgnoreCase),
                TestContext.CancellationToken);
            Assert.IsTrue(sawCircuitBreakerFault, "Expected harness.Faulted to record CircuitBreakerOpenException.");

            // First delayed redelivery at 7s still fast-fails (CB ResetInterval is 20s) and schedules the 23s redelivery.
            timeProvider.Advance(TimeSpan.FromSeconds(7));
            await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(23), cancellationToken: TestContext.CancellationToken);
            Assert.AreEqual(2, state.InvocationCount);

            // Advance 23s (total 30s > ResetInterval 20s) -> CB transitions HalfOpen, 3rd invocation succeeds and closes CB.
            timeProvider.Advance(TimeSpan.FromSeconds(23));

            Assert.IsTrue(
                await harness.Consumed.AnyAsync<WorkItem>(m => m.Id == "trip-and-recover", TestContext.CancellationToken),
                "Expected delayed redelivery to succeed after circuit breaker ResetInterval elapsed.");
            Assert.AreEqual(3, state.InvocationCount);
        }
        finally
        {
            await harness.StopAsync(TestContext.CancellationToken);
        }
    }

    [TestMethod]
    public async Task RateLimiter_PacesDeliveries_ExtendsLeaseHeartbeatDuringWait_AndDelaysCreditGrantUntilCapacity()
    {
        string endpointName = $"rl-rt-{Guid.NewGuid():N}";
        var timeProvider = new ManualTimeProvider();
        var stream = new CreditTrackingConsumeStream(initialCredits: 2);
        var transport = new SingleEndpointTransport(stream);
        var consumerTracker = new InvocationTracker();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton(consumerTracker);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts =>
            {
                opts.ServiceAddress = new Uri("http://localhost:5099");
                opts.ApplicationName = "rl-runtime-test";
                opts.DeliveryLeaseHeartbeatInterval = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint(endpointName, ep =>
            {
                ep.ConcurrencyLimit = 2;
                ep.UseRateLimit(rl => rl.FixedWindow(permitLimit: 1, window: TimeSpan.FromSeconds(10)));
                ep.ConfigureConsumer<TrackingWorkItemConsumer>();
            });
        });
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hostedService = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var registry = provider.GetRequiredService<MessageTypeRegistry>();

        await hostedService.StartAsync(TestContext.CancellationToken);
        try
        {
            stream.Enqueue(CreateDelivery("rl-1", new WorkItem("first"), registry, serializer, timeProvider));
            stream.Enqueue(CreateDelivery("rl-2", new WorkItem("second"), registry, serializer, timeProvider));

            // First delivery consumes the single permit immediately and settles;
            // second delivery waits inside EndpointRateLimiter.AcquireAsync while heartbeater stays active.
            await stream.WaitForSettlementCountAsync(1, TestContext.CancellationToken);
            Assert.AreEqual(1, consumerTracker.Count);
            Assert.AreEqual(0, stream.TotalGrantedCredits, "Credit replenishment must wait until rate limiter has capacity.");

            // Wait until the heartbeat timer (3s) and rate-limit timer (10s) are scheduled, then advance 3s.
            await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(3), cancellationToken: TestContext.CancellationToken);
            await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(10), cancellationToken: TestContext.CancellationToken);
            timeProvider.Advance(TimeSpan.FromSeconds(3));
            await WaitUntilAsync(() => stream.HeartbeatCount >= 1, "Expected lease heartbeat while waiting on rate limiter.");
            Assert.AreEqual(1, consumerTracker.Count, "Second delivery must still be paced before window expires.");

            // Advance past the 10s window -> second delivery acquires permit and completes.
            timeProvider.Advance(TimeSpan.FromSeconds(8));
            await stream.WaitForSettlementCountAsync(2, TestContext.CancellationToken);
            Assert.AreEqual(2, consumerTracker.Count);
            Assert.AreEqual(2, stream.AckCount);
        }
        finally
        {
            await hostedService.StopAsync(TestContext.CancellationToken);
        }
    }

    [TestMethod]
    public async Task StopAsync_WhileKillSwitchOpenOrRateLimited_CompletesGracefully()
    {
        // Sub-case A: Kill Switch is Open when stream drops (StopAsync cancels WaitUntilReconnectAllowedAsync).
        {
            string endpointName = $"stop-ks-{Guid.NewGuid():N}";
            var timeProvider = new ManualTimeProvider();
            var state = new ScriptedFailureState(failCount: 1);
            var stream = new CreditTrackingConsumeStream(initialCredits: 1);
            var transport = new SingleEndpointTransport(stream);

            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<TimeProvider>(timeProvider);
            services.AddSingleton(state);
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opts =>
                {
                    opts.ServiceAddress = new Uri("http://localhost:5099");
                    opts.ApplicationName = "stop-ks-test";
                    opts.ShutdownTimeout = TimeSpan.FromSeconds(2);
                });
                cfg.ReceiveEndpoint(endpointName, ep =>
                {
                    ep.ConcurrencyLimit = 1;
                    ep.UseKillSwitch(ks => ks
                        .SetActivationThreshold(1)
                        .SetTripThreshold(1.0)
                        .SetRestartTimeout(TimeSpan.FromMinutes(10)));
                    ep.ConfigureConsumer<ScriptedFailureConsumer>();
                });
            });
            services.AddSingleton<IBrokerGrpcTransport>(transport);

            await using ServiceProvider provider = services.BuildServiceProvider();
            ServiceBrokerClientHostedService hostedService = provider.GetServices<IHostedService>()
                .OfType<ServiceBrokerClientHostedService>()
                .Single();
            var serializer = provider.GetRequiredService<IMessageSerializer>();
            var registry = provider.GetRequiredService<MessageTypeRegistry>();

            await hostedService.StartAsync(TestContext.CancellationToken);
            stream.Enqueue(CreateDelivery("ks-stop-1", new WorkItem("trip"), registry, serializer, timeProvider));
            await stream.WaitForSettlementCountAsync(1, TestContext.CancellationToken);
            await WaitUntilAsync(
                () => provider.GetRequiredService<IEndpointStreamStateProvider>().GetEndpointState(endpointName) == EndpointStreamState.Paused,
                "Kill switch did not trip before stop test.");

            // Drop the stream so worker enters WaitUntilReconnectAllowedAsync while Kill Switch is Open.
            stream.CompleteServerEvents();
            await WaitUntilAsync(
                () => provider.GetRequiredService<IEndpointStreamStateProvider>().GetEndpointState(endpointName) == EndpointStreamState.Reconnecting,
                "Endpoint did not transition to Reconnecting after stream close.");

            await hostedService.StopAsync(TestContext.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.AreEqual(1, transport.OpenStreamCount, "Worker must not reconnect while Kill Switch is Open.");
        }

        // Sub-case B: Delivery blocked waiting on EndpointRateLimiter.AcquireAsync exits promptly on StopAsync.
        {
            string endpointName = $"stop-rl-{Guid.NewGuid():N}";
            var timeProvider = new ManualTimeProvider();
            var stream = new CreditTrackingConsumeStream(initialCredits: 2);
            var transport = new SingleEndpointTransport(stream);
            var consumerTracker = new InvocationTracker();

            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<TimeProvider>(timeProvider);
            services.AddSingleton(consumerTracker);
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opts =>
                {
                    opts.ServiceAddress = new Uri("http://localhost:5099");
                    opts.ApplicationName = "stop-rl-test";
                    opts.ShutdownTimeout = TimeSpan.FromSeconds(1);
                });
                cfg.ReceiveEndpoint(endpointName, ep =>
                {
                    ep.ConcurrencyLimit = 2;
                    ep.UseRateLimit(rl => rl.FixedWindow(permitLimit: 1, window: TimeSpan.FromMinutes(10)));
                    ep.ConfigureConsumer<TrackingWorkItemConsumer>();
                });
            });
            services.AddSingleton<IBrokerGrpcTransport>(transport);

            await using ServiceProvider provider = services.BuildServiceProvider();
            ServiceBrokerClientHostedService hostedService = provider.GetServices<IHostedService>()
                .OfType<ServiceBrokerClientHostedService>()
                .Single();
            var serializer = provider.GetRequiredService<IMessageSerializer>();
            var registry = provider.GetRequiredService<MessageTypeRegistry>();

            await hostedService.StartAsync(TestContext.CancellationToken);
            stream.Enqueue(CreateDelivery("rl-stop-1", new WorkItem("one"), registry, serializer, timeProvider));
            stream.Enqueue(CreateDelivery("rl-stop-2", new WorkItem("two"), registry, serializer, timeProvider));

            await stream.WaitForSettlementCountAsync(1, TestContext.CancellationToken);
            await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromMinutes(10), cancellationToken: TestContext.CancellationToken);

            await hostedService.StopAsync(TestContext.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.AreEqual(1, consumerTracker.Count);
        }
    }

    [TestMethod]
    public async Task GlobalResiliencePolicies_IsolateStatePerEndpoint()
    {
        var timeProvider = new ManualTimeProvider();
        var badState = new SelectiveFailureState("bad");

        var services = new ServiceCollection();
        services.AddSingleton(badState);
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.UseKillSwitch(ks => ks
                    .SetActivationThreshold(2)
                    .SetTripThreshold(0.5)
                    .SetRestartTimeout(TimeSpan.FromMinutes(5)));
                cfg.UseCircuitBreaker(cb =>
                {
                    cb.ActiveThreshold = 2;
                    cb.TripThreshold = 0.5;
                    cb.ResetInterval = TimeSpan.FromMinutes(5);
                });
                cfg.ReceiveEndpoint("bad-endpoint", ep =>
                {
                    ep.ConcurrencyLimit = 1;
                    ep.ConfigureConsumer<SelectiveFailureConsumer>();
                });
                cfg.ReceiveEndpoint("good-endpoint", ep =>
                {
                    ep.ConcurrencyLimit = 1;
                    ep.ConfigureConsumer<SelectiveFailureConsumer>();
                });
            },
            h =>
            {
                h.TimeProvider = timeProvider;
                h.TestInactivityTimeout = TimeSpan.FromSeconds(2);
            });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint badEp = await harness.Bus.GetSendEndpointAsync("bad-endpoint", TestContext.CancellationToken);
            ISendEndpoint goodEp = await harness.Bus.GetSendEndpointAsync("good-endpoint", TestContext.CancellationToken);

            // Trip both Kill Switch and Circuit Breaker on bad-endpoint.
            await badEp.SendAsync(new WorkItem("bad-1"), TestContext.CancellationToken);
            await badEp.SendAsync(new WorkItem("bad-2"), TestContext.CancellationToken);

            IEndpointStreamStateProvider stateProvider = provider.GetRequiredService<IEndpointStreamStateProvider>();
            await WaitUntilAsync(
                () => stateProvider.GetEndpointState("bad-endpoint") == EndpointStreamState.Paused,
                "bad-endpoint should have paused via Kill Switch.");

            EndpointResilienceRegistry registry = provider.GetRequiredService<EndpointResilienceRegistry>();
            Assert.AreEqual(KillSwitchState.Open, registry.GetForEndpoint("bad-endpoint").KillSwitch!.State);
            Assert.AreEqual(CircuitBreakerState.Open, registry.GetForEndpoint("bad-endpoint").CircuitBreaker!.State);

            // good-endpoint remains completely unaffected.
            Assert.AreEqual(EndpointStreamState.Connected, stateProvider.GetEndpointState("good-endpoint"));
            Assert.AreEqual(KillSwitchState.Closed, registry.GetForEndpoint("good-endpoint").KillSwitch!.State);
            Assert.AreEqual(CircuitBreakerState.Closed, registry.GetForEndpoint("good-endpoint").CircuitBreaker!.State);

            await goodEp.SendAsync(new WorkItem("good-1"), TestContext.CancellationToken);
            Assert.IsTrue(
                await harness.Consumed.AnyAsync<WorkItem>(m => m.Id == "good-1", TestContext.CancellationToken),
                "good-endpoint must continue consuming normally when bad-endpoint is tripped.");
        }
        finally
        {
            await harness.StopAsync(TestContext.CancellationToken);
        }
    }

    [TestMethod]
    public async Task HostedService_HighConcurrencyWithStrictRateLimit_EmitsEventId5009Warning()
    {
        var loggerProvider = new CapturingLoggerProvider();
        var stream = new CreditTrackingConsumeStream(initialCredits: 10);
        var transport = new SingleEndpointTransport(stream);

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider).SetMinimumLevel(LogLevel.Warning));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts =>
            {
                opts.ServiceAddress = new Uri("http://localhost:5099");
                opts.ApplicationName = "warn-5009-test";
            });
            cfg.ReceiveEndpoint("throttled-endpoint", ep =>
            {
                ep.ConcurrencyLimit = 10;
                // (10 - 1) / (1 / 5s) = 45s > 30s threshold -> emits Warning EventId 5009
                ep.UseRateLimit(rl => rl.FixedWindow(permitLimit: 1, window: TimeSpan.FromSeconds(5)));
                ep.ConfigureConsumer<NoOpWorkItemConsumer>();
            });
        });
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hostedService = provider.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hostedService.StartAsync(TestContext.CancellationToken);
        try
        {
            Assert.IsTrue(
                loggerProvider.Entries.Any(e => e.Level == LogLevel.Warning && e.EventId.Id == ClientLogEventIds.RateLimitConcurrencyWarning),
                "Expected Warning EventId 5009 when (ConcurrencyLimit - 1) / permitsPerSecond > 30s.");
        }
        finally
        {
            await hostedService.StopAsync(TestContext.CancellationToken);
        }
    }

    private static MeterListener CreateActiveStreamsListener(string endpointName, Action<long> onDelta)
    {
        var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.grpc.streams.active")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName
                    && string.Equals(tag.Value?.ToString(), endpointName, StringComparison.OrdinalIgnoreCase))
                {
                    onDelta(measurement);
                    return;
                }
            }
        });
        listener.Start();
        return listener;
    }

    private static ReceivedClientDelivery CreateDelivery<T>(
        string deliveryId,
        T payload,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider)
        where T : class
    {
        string urn = registry.Register<T>().PrimaryUrn;
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = urn,
            MessageTypes = [urn],
            Payload = JsonSerializer.SerializeToElement(payload),
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            SentAt = timeProvider.GetUtcNow(),
            SourceService = "resilience-runtime-tests",
        };
        ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);
        var brokerInfo = new ServiceBrokerReceiveInfo(
            deliveryId,
            Guid.CreateVersion7(),
            Guid.CreateVersion7(),
            0,
            "sb://test/queue",
            "sb://test/contract",
            0,
            0,
            timeProvider.GetUtcNow().AddSeconds(15));

        return new ReceivedClientDelivery(deliveryId, bytes, brokerInfo, ExpectsResponse: false);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string failureMessage, TimeSpan? timeout = null)
    {
        TimeSpan maxWait = timeout ?? TimeSpan.FromSeconds(5);
        long start = TimeProvider.System.GetTimestamp();
        while (!condition())
        {
            if (TimeProvider.System.GetElapsedTime(start) >= maxWait)
            {
                Assert.Fail(failureMessage);
            }

            await Task.Delay(TimeSpan.FromMilliseconds(5)).ConfigureAwait(false);
        }
    }

    private sealed record WorkItem(string Id);

    private sealed class ScriptedFailureState(int failCount)
    {
        private int _remainingFailures = failCount;

        public bool ShouldFail() => Interlocked.Decrement(ref _remainingFailures) >= 0;
    }

    private sealed class ScriptedFailureConsumer(ScriptedFailureState state) : IConsumer<WorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<WorkItem> context, CancellationToken cancellationToken)
        {
            if (state.ShouldFail())
            {
                throw new InvalidOperationException($"Simulated failure for {context.Message.Id}.");
            }

            return Task.CompletedTask;
        }
    }

    private sealed class CircuitBreakerConsumerState(int failCount)
    {
        private int _invocationCount;

        public int InvocationCount => Volatile.Read(ref _invocationCount);

        public bool ShouldFail() => Interlocked.Increment(ref _invocationCount) <= failCount;
    }

    private sealed class CircuitBreakerTestConsumer(CircuitBreakerConsumerState state) : IConsumer<WorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<WorkItem> context, CancellationToken cancellationToken)
        {
            if (state.ShouldFail())
            {
                throw new InvalidOperationException($"CB simulated failure for {context.Message.Id}.");
            }

            return Task.CompletedTask;
        }
    }

    private sealed class InvocationTracker
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public void Record() => Interlocked.Increment(ref _count);
    }

    private sealed class TrackingWorkItemConsumer(InvocationTracker tracker) : IConsumer<WorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<WorkItem> context, CancellationToken cancellationToken)
        {
            tracker.Record();
            return Task.CompletedTask;
        }
    }

    private sealed class SelectiveFailureState(string failPrefix)
    {
        public bool ShouldFail(string id) => id.StartsWith(failPrefix, StringComparison.OrdinalIgnoreCase);
    }

    private sealed class SelectiveFailureConsumer(SelectiveFailureState state) : IConsumer<WorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<WorkItem> context, CancellationToken cancellationToken)
        {
            if (state.ShouldFail(context.Message.Id))
            {
                throw new InvalidOperationException($"Selective failure for {context.Message.Id}.");
            }

            return Task.CompletedTask;
        }
    }

    private sealed class NoOpWorkItemConsumer : IConsumer<WorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<WorkItem> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class SequencedEndpointTransport(IReadOnlyList<IBrokerConsumeStream> streams) : IBrokerGrpcTransport
    {
        private int _openStreamCount;

        public int OpenStreamCount => Volatile.Read(ref _openStreamCount);

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(0);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(new ScheduledTransportResult(Guid.CreateVersion7(), Guid.CreateVersion7(), message.ScheduledEnqueueTimeUtc));

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            Task.FromResult(false);
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<BrokerRequestTransportResponse> RequestAsync(
            string? destinationEndpoint,
            Guid requestMessageId,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            int index = Interlocked.Increment(ref _openStreamCount) - 1;
            return Task.FromResult(streams[Math.Min(index, streams.Count - 1)]);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class SingleEndpointTransport(IBrokerConsumeStream stream) : IBrokerGrpcTransport
    {
        private int _openStreamCount;

        public int OpenStreamCount => Volatile.Read(ref _openStreamCount);

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(0);

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            Task.FromResult(new ScheduledTransportResult(Guid.CreateVersion7(), Guid.CreateVersion7(), message.ScheduledEnqueueTimeUtc));

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            Task.FromResult(false);
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<BrokerRequestTransportResponse> RequestAsync(
            string? destinationEndpoint,
            Guid requestMessageId,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            Interlocked.Increment(ref _openStreamCount);
            return Task.FromResult(stream);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class CreditTrackingConsumeStream : IBrokerConsumeStream
    {
        private readonly Lock _gate = new();
        private readonly Queue<ReceivedClientDelivery> _pending = new();
        private readonly Channel<ConsumeServerEvent> _events = Channel.CreateUnbounded<ConsumeServerEvent>();
        private readonly List<TaskCompletionSource> _settlementWaiters = [];
        private int _availableCredits;
        private int _totalGrantedCredits;
        private int _ackCount;
        private int _deadLetterCount;
        private int _heartbeatCount;

        public CreditTrackingConsumeStream(int initialCredits) =>
            _availableCredits = initialCredits;

        public int TotalGrantedCredits => Volatile.Read(ref _totalGrantedCredits);
        public int AckCount => Volatile.Read(ref _ackCount);
        public int DeadLetterCount => Volatile.Read(ref _deadLetterCount);
        public int HeartbeatCount => Volatile.Read(ref _heartbeatCount);
        public int QueuedCount
        {
            get
            {
                lock (_gate)
                {
                    return _pending.Count;
                }
            }
        }

        public void Enqueue(ReceivedClientDelivery delivery)
        {
            lock (_gate)
            {
                _pending.Enqueue(delivery);
                DispatchAvailableLocked();
            }
        }

        public void CompleteServerEvents() => _events.Writer.TryComplete();

        public Task WaitForSettlementCountAsync(int targetCount, CancellationToken cancellationToken)
        {
            TaskCompletionSource waiter;
            lock (_gate)
            {
                if (_ackCount + _deadLetterCount >= targetCount)
                {
                    return Task.CompletedTask;
                }

                waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _settlementWaiters.Add(waiter);
            }

            return AwaitSettlementCountAsync(targetCount, waiter, cancellationToken);
        }

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ConsumeServerEvent item in _events.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return item;
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            TaskCompletionSource[]? toSignal = null;
            lock (_gate)
            {
                if (settlement.IsAck)
                {
                    _ackCount++;
                }
                else if (settlement.NackAction == ClientNackAction.DeadLetter)
                {
                    _deadLetterCount++;
                }

                if (_settlementWaiters.Count > 0)
                {
                    toSignal = [.. _settlementWaiters];
                    _settlementWaiters.Clear();
                }
            }

            if (toSignal is not null)
            {
                for (int i = 0; i < toSignal.Length; i++)
                {
                    toSignal[i].TrySetResult();
                }
            }

            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                _totalGrantedCredits += additionalCredits;
                _availableCredits += additionalCredits;
                DispatchAvailableLocked();
            }

            return Task.CompletedTask;
        }

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _heartbeatCount);
            return Task.CompletedTask;
        }

        public Task SendDrainAsync(CancellationToken cancellationToken)
        {
            _events.Writer.TryComplete();
            return Task.CompletedTask;
        }

        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync()
        {
            _events.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }

        private async Task AwaitSettlementCountAsync(
            int targetCount,
            TaskCompletionSource initialWaiter,
            CancellationToken cancellationToken)
        {
            TaskCompletionSource waiter = initialWaiter;
            while (true)
            {
                await waiter.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken).ConfigureAwait(false);
                lock (_gate)
                {
                    if (_ackCount + _deadLetterCount >= targetCount)
                    {
                        return;
                    }

                    waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _settlementWaiters.Add(waiter);
                }
            }
        }

        private void DispatchAvailableLocked()
        {
            while (_availableCredits > 0 && _pending.TryDequeue(out ReceivedClientDelivery? delivery))
            {
                _availableCredits--;
                _events.Writer.TryWrite(new ConsumeServerEvent(ConsumeServerEventKind.Delivery, Delivery: delivery));
            }
        }
    }

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new CapturingLogger(Entries);

        public void Dispose()
        {
        }

        private sealed class CapturingLogger(ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId, formatter(state, exception)));
        }
    }
}
