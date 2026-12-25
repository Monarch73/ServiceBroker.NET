using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Deterministic virtual-time unit tests for <see cref="EndpointRateLimiter"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class EndpointRateLimiterTests
{
    private static readonly int[] ExpectedFifoOrder = [1, 2];

    [TestMethod]
    public async Task FixedWindow_BlocksAfterLimitAndResetsAtWindowBoundary()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.FixedWindow,
            permitLimit: 2,
            window: TimeSpan.FromSeconds(10),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        using var limiter = new EndpointRateLimiter(
            $"rl-fixed-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        await limiter.AcquireAsync();
        await limiter.AcquireAsync();

        Task third = limiter.AcquireAsync().AsTask();
        Assert.IsFalse(third.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(9));
        Assert.IsFalse(third.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(1));
        await third.WaitAsync(TimeSpan.FromSeconds(2));

        // Second permit of the new window is immediately available.
        await limiter.AcquireAsync();

        // Fifth permit waits for the next full window rollover.
        Task fifth = limiter.AcquireAsync().AsTask();
        Assert.IsFalse(fifth.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(10));
        await fifth.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [TestMethod]
    public async Task SlidingWindow_ReleasesPermitsAsOldestSegmentExpires()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.SlidingWindow,
            permitLimit: 4,
            window: TimeSpan.FromSeconds(10),
            segmentsPerWindow: 2,
            tokensPerPeriod: 0);

        using var limiter = new EndpointRateLimiter(
            $"rl-sliding-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        // Segment 0 [0..5s): consume 2 permits.
        await limiter.AcquireAsync();
        await limiter.AcquireAsync();

        // Segment 1 [5..10s): consume 2 more permits (total 4 in active window).
        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await limiter.AcquireAsync();
        await limiter.AcquireAsync();

        // At t=6s, all 4 permits are still active; oldest 2 expire at t=10s.
        timeProvider.Advance(TimeSpan.FromSeconds(1));
        Task fifth = limiter.AcquireAsync().AsTask();
        Task sixth = limiter.AcquireAsync().AsTask();
        Task seventh = limiter.AcquireAsync().AsTask();
        Assert.IsFalse(fifth.IsCompleted);
        Assert.IsFalse(sixth.IsCompleted);
        Assert.IsFalse(seventh.IsCompleted);

        // At t=10s, segment 0 expires releasing 2 permits (fifth & sixth), while seventh waits until t=15s.
        timeProvider.Advance(TimeSpan.FromSeconds(4));
        await fifth.WaitAsync(TimeSpan.FromSeconds(2));
        await sixth.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.IsFalse(seventh.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await seventh.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [TestMethod]
    public async Task TokenBucket_SupportsBurstRefillAndCapsAtBucketCapacity()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.TokenBucket,
            permitLimit: 3,
            window: TimeSpan.FromSeconds(10),
            segmentsPerWindow: 1,
            tokensPerPeriod: 2);

        using var limiter = new EndpointRateLimiter(
            $"rl-bucket-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        // Initial burst consumes all 3 tokens.
        await limiter.AcquireAsync();
        await limiter.AcquireAsync();
        await limiter.AcquireAsync();

        Task fourth = limiter.AcquireAsync().AsTask();
        Task fifth = limiter.AcquireAsync().AsTask();
        Task sixth = limiter.AcquireAsync().AsTask();
        Assert.IsFalse(fourth.IsCompleted);

        // First replenish period adds 2 tokens -> releases fourth & fifth only.
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        await fourth.WaitAsync(TimeSpan.FromSeconds(2));
        await fifth.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.IsFalse(sixth.IsCompleted);

        // Second replenish adds 2 tokens -> releases sixth (1 remains).
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        await sixth.WaitAsync(TimeSpan.FromSeconds(2));

        // Idle rollover over many periods caps available tokens at bucket capacity (3).
        timeProvider.Advance(TimeSpan.FromSeconds(50));
        await limiter.AcquireAsync();
        await limiter.AcquireAsync();
        await limiter.AcquireAsync();

        Task overflow = limiter.AcquireAsync().AsTask();
        Assert.IsFalse(overflow.IsCompleted);
    }

    [TestMethod]
    public async Task AcquireAsync_WaiterCancellation_RemovesWaiterWithoutLeakingOrBlockingOthers()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.FixedWindow,
            permitLimit: 1,
            window: TimeSpan.FromSeconds(5),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        using var limiter = new EndpointRateLimiter(
            $"rl-cancel-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        await limiter.AcquireAsync();

        using var cts = new CancellationTokenSource();
        Task canceledWaiter = limiter.AcquireAsync(cts.Token).AsTask();
        Task liveWaiter = limiter.AcquireAsync().AsTask();

        await cts.CancelAsync();
        await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => canceledWaiter);
        Assert.IsFalse(liveWaiter.IsCompleted);

        // Next window immediately grants the live waiter without wasting a permit on the canceled waiter.
        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await liveWaiter.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [TestMethod]
    public async Task AcquireAsync_MaintainsFifoOrderAcrossQueuedWaiters()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.FixedWindow,
            permitLimit: 1,
            window: TimeSpan.FromSeconds(5),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        using var limiter = new EndpointRateLimiter(
            $"rl-fifo-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        await limiter.AcquireAsync();

        var completionOrder = new List<int>();
        var sync = new Lock();

        async Task WaitAndRecordAsync(int id)
        {
            await limiter.AcquireAsync().ConfigureAwait(false);
            lock (sync)
            {
                completionOrder.Add(id);
            }
        }

        Task first = WaitAndRecordAsync(1);
        Task second = WaitAndRecordAsync(2);

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await first.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.IsFalse(second.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await second.WaitAsync(TimeSpan.FromSeconds(2));

        CollectionAssert.AreEqual(ExpectedFifoOrder, completionOrder);
    }

    [TestMethod]
    public async Task WaitForCapacityAsync_DoesNotConsumePermitAndWaitsForConsumingWaiters()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.FixedWindow,
            permitLimit: 1,
            window: TimeSpan.FromSeconds(5),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        using var limiter = new EndpointRateLimiter(
            $"rl-cap-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        // When capacity is available, WaitForCapacityAsync completes immediately without consuming.
        await limiter.WaitForCapacityAsync();
        await limiter.AcquireAsync();

        Task capacityWait = limiter.WaitForCapacityAsync().AsTask();
        Assert.IsFalse(capacityWait.IsCompleted);

        // When window rolls over with no consuming waiters, capacityWait wakes and permit remains free.
        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await capacityWait.WaitAsync(TimeSpan.FromSeconds(2));
        await limiter.AcquireAsync();

        // Queue a consuming waiter before a capacity waiter: capacity waiter stays blocked until a window has free capacity.
        Task consumerWait = limiter.AcquireAsync().AsTask();
        Task secondCapacityWait = limiter.WaitForCapacityAsync().AsTask();

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await consumerWait.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.IsFalse(secondCapacityWait.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await secondCapacityWait.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [TestMethod]
    public async Task Dispose_CancelsPendingWaitersAndRejectsSubsequentCalls()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.FixedWindow,
            permitLimit: 1,
            window: TimeSpan.FromSeconds(10),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        var limiter = new EndpointRateLimiter(
            $"rl-dispose-{Guid.NewGuid():N}",
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        await limiter.AcquireAsync();
        Task pendingAcquire = limiter.AcquireAsync().AsTask();
        Task pendingCapacity = limiter.WaitForCapacityAsync().AsTask();

        limiter.Dispose();
        limiter.Dispose(); // Idempotent.

        await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => pendingAcquire);
        await Assert.ThrowsExactlyAsync<TaskCanceledException>(() => pendingCapacity);
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => limiter.AcquireAsync().AsTask());
        await Assert.ThrowsExactlyAsync<ObjectDisposedException>(() => limiter.WaitForCapacityAsync().AsTask());
    }

    [TestMethod]
    public async Task AcquireAsync_RecordsRateLimitWaitDurationMetric()
    {
        string endpointName = $"rl-metric-{Guid.NewGuid():N}";
        var recordedWaits = new List<double>();
        var sync = new Lock();

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.rate_limit.wait.duration")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<double>((_, measurement, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName
                    && Equals(tag.Value, endpointName))
                {
                    lock (sync)
                    {
                        recordedWaits.Add(measurement);
                    }
                }
            }
        });
        listener.Start();

        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.FixedWindow,
            permitLimit: 1,
            window: TimeSpan.FromSeconds(5),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        using var limiter = new EndpointRateLimiter(
            endpointName,
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        await limiter.AcquireAsync();
        timeProvider.Advance(TimeSpan.FromSeconds(2));
        Task waiting = limiter.AcquireAsync().AsTask();

        timeProvider.Advance(TimeSpan.FromSeconds(3));
        await waiting.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.HasCount(1, recordedWaits);
        Assert.AreEqual(3000.0, recordedWaits[0], delta: 0.01);
    }

    [TestMethod]
    public void Constructor_TokenBucketWithNonPositiveTokensPerPeriod_ThrowsArgumentOutOfRangeException()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.TokenBucket,
            permitLimit: 3,
            window: TimeSpan.FromSeconds(10),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() =>
            new EndpointRateLimiter(
                $"rl-invalid-bucket-{Guid.NewGuid():N}",
                policy,
                timeProvider,
                NullLogger<EndpointRateLimiter>.Instance));
    }

    [TestMethod]
    public async Task WaitForCapacityAsync_DoesNotRecordRateLimitWaitDurationMetric()
    {
        string endpointName = $"rl-cap-metric-{Guid.NewGuid():N}";
        var recordedWaits = new List<double>();
        var sync = new Lock();

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.rate_limit.wait.duration")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<double>((_, measurement, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName
                    && Equals(tag.Value, endpointName))
                {
                    lock (sync)
                    {
                        recordedWaits.Add(measurement);
                    }
                }
            }
        });
        listener.Start();

        var timeProvider = new ManualTimeProvider();
        var policy = new RateLimitPolicyDefinition(
            isEnabled: true,
            algorithm: RateLimitAlgorithm.FixedWindow,
            permitLimit: 1,
            window: TimeSpan.FromSeconds(5),
            segmentsPerWindow: 1,
            tokensPerPeriod: 0);

        using var limiter = new EndpointRateLimiter(
            endpointName,
            policy,
            timeProvider,
            NullLogger<EndpointRateLimiter>.Instance);

        await limiter.AcquireAsync();
        Task capacityWait = limiter.WaitForCapacityAsync().AsTask();
        Assert.IsFalse(capacityWait.IsCompleted);

        timeProvider.Advance(TimeSpan.FromSeconds(5));
        await capacityWait.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.IsEmpty(recordedWaits);
    }
}
