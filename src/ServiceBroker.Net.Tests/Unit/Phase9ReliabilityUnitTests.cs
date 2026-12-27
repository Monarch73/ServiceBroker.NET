using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Phase 9 unit tests covering <c>UT-06</c>, <c>FR-036</c>–<c>FR-039</c>, and <c>ADR-008</c>:
/// Tier 1 immediate retry policies (<c>None</c>, <c>Immediate</c>, <c>Interval</c>, <c>Intervals</c>, <c>Exponential</c> + jitter,
/// <c>Handle&lt;T&gt;</c>, <c>Ignore&lt;T&gt;</c>, &gt;30s startup warning), Tier 2 delayed redelivery config,
/// downstream buffer clearing between retry attempts, and <see cref="PoisonMessageGuard"/> bounded LRU quarantine.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase9ReliabilityUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void RetryPoliciesEvaluateAllModesExceptionFiltersAndMaxTotalDelayWarning()
    {
        // 1. None
        var none = new RetryConfigurator();
        none.None();
        RetryPolicyDefinition noneDef = none.Build();
        Assert.IsFalse(noneDef.IsEnabled);
        Assert.IsFalse(noneDef.ShouldRetry(new InvalidOperationException("boom")));
        Assert.IsFalse(noneDef.TryGetDelay(0, out _));

        // 2. Immediate
        var imm = new RetryConfigurator();
        imm.Immediate(3);
        RetryPolicyDefinition immDef = imm.Build();
        Assert.IsTrue(immDef.TryGetDelay(0, out TimeSpan d0) && d0 == TimeSpan.Zero);
        Assert.IsTrue(immDef.TryGetDelay(2, out TimeSpan d2) && d2 == TimeSpan.Zero);
        Assert.IsFalse(immDef.TryGetDelay(3, out _));
        Assert.IsFalse(immDef.ShouldRetry(new MessageSerializationException("bad json")));

        // 3. Interval
        var fixedInt = new RetryConfigurator();
        fixedInt.Interval(2, TimeSpan.FromMilliseconds(250));
        RetryPolicyDefinition fixedDef = fixedInt.Build();
        Assert.IsTrue(fixedDef.TryGetDelay(1, out TimeSpan fd) && fd == TimeSpan.FromMilliseconds(250));
        Assert.AreEqual(TimeSpan.FromMilliseconds(500), fixedDef.ComputeMaxTotalDelay());

        // 4. Intervals + > 30s warning threshold check
        var seq = new RetryConfigurator();
        seq.Intervals(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(20));
        RetryPolicyDefinition seqDef = seq.Build();
        Assert.IsTrue(seqDef.TryGetDelay(0, out TimeSpan s0) && s0 == TimeSpan.FromSeconds(10));
        Assert.IsTrue(seqDef.TryGetDelay(2, out TimeSpan s2) && s2 == TimeSpan.FromSeconds(20));
        Assert.AreEqual(TimeSpan.FromSeconds(45), seqDef.ComputeMaxTotalDelay());
        Assert.IsGreaterThan(TimeSpan.FromSeconds(30), seqDef.ComputeMaxTotalDelay());

        // 5. Exponential with jitter & deterministic bounds
        var exp = new RetryConfigurator();
        exp.Exponential(4, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(1), useJitter: true);
        RetryPolicyDefinition expDef = exp.Build();
        Assert.IsTrue(expDef.TryGetDelay(2, out TimeSpan eMin, randomSample: 0.0) && eMin == TimeSpan.FromMilliseconds(100));
        Assert.IsTrue(expDef.TryGetDelay(2, out TimeSpan eMax, randomSample: 1.0) && eMax == TimeSpan.FromMilliseconds(400));
        Assert.IsTrue(expDef.TryGetDelay(3, out TimeSpan eCap, randomSample: 1.0) && eCap == TimeSpan.FromMilliseconds(800));

        // 6. Handle<T> & Ignore<T> precedence (Ignore always wins over Handle!)
        var filtered = new RetryConfigurator();
        filtered.Immediate(3)
            .Handle<InvalidOperationException>(static ex => ex.Message.Contains("transient", StringComparison.Ordinal))
            .Ignore<InvalidOperationException>(static ex => ex.Message.Contains("fatal", StringComparison.Ordinal));
        RetryPolicyDefinition filtDef = filtered.Build();
        Assert.IsTrue(filtDef.ShouldRetry(new InvalidOperationException("transient error")));
        Assert.IsFalse(filtDef.ShouldRetry(new InvalidOperationException("transient fatal error")));
        Assert.IsFalse(filtDef.ShouldRetry(new ArgumentException("other")));

        // 7. Delayed redelivery rejects sub-1-second intervals (SQL Server TIMER integer-second granularity)
        var delayed = new DelayedRedeliveryConfigurator();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => delayed.Intervals(TimeSpan.FromMilliseconds(500)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => delayed.Exponential(2, TimeSpan.FromMilliseconds(500), TimeSpan.FromSeconds(5)));

        delayed.Intervals(TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(10)).Ignore<ArgumentException>();
        RetryPolicyDefinition delayedDef = delayed.Build();
        Assert.IsTrue(delayedDef.TryGetDelay(0, out TimeSpan dt0) && dt0 == TimeSpan.FromSeconds(2));
        Assert.IsTrue(delayedDef.TryGetDelay(1, out TimeSpan dt1) && dt1 == TimeSpan.FromSeconds(10));
        Assert.IsFalse(delayedDef.ShouldRetry(new ArgumentException("non-retryable")));
    }

    [TestMethod]
    public async Task MessageDispatcherImmediateRetriesClearBuffersAndRouteToDelayedOrDlq()
    {
        var tracker = new AttemptTracker();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(tracker);
        services.AddSingleton<IBrokerGrpcTransport>(new NoOpTransport());

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "retry-unit");
            cfg.ReceiveEndpoint("retry-succeed", ep =>
            {
                ep.ConfigureConsumer<SucceedOnThirdAttemptConsumer>();
                ep.UseImmediateRetry(r => r.Immediate(3));
            });
            cfg.ReceiveEndpoint("retry-to-delayed", ep =>
            {
                ep.ConfigureConsumer<AlwaysTransientFailConsumer>();
                ep.UseImmediateRetry(r => r.Immediate(2));
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)));
            });
            cfg.ReceiveEndpoint("ignore-to-dlq", ep =>
            {
                ep.ConfigureConsumer<ArgumentFailConsumer>();
                ep.UseImmediateRetry(r => r.Immediate(3).Ignore<ArgumentException>());
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(5)).Ignore<ArgumentException>());
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new RetryItem("ITEM-1"), registry, "caller"));
        var baseDelivery = new ReceivedClientDelivery(
            "del-r1",
            payload,
            new ServiceBrokerReceiveInfo("del-r1", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        // 1. Fails attempts 0 & 1 (each buffering a downstream send), succeeds on attempt 2 -> ACK carries ONLY 1 downstream send!
        ClientEndpointRegistration epSucceed = config.Endpoints.Single(static e => e.EndpointName == "retry-succeed");
        DeliverySettlementRequest ack = await dispatcher.DispatchAsync(epSucceed, baseDelivery, TestContext.CancellationToken);
        Assert.IsTrue(ack.IsAck);
        Assert.AreEqual(3, tracker.SeenRetryAttempts.Count);
        Assert.IsNotNull(ack.DownstreamSends);
        Assert.AreEqual(1, ack.DownstreamSends.Count, "Failed attempts 1 & 2 MUST discard buffered downstream sends (FR-036).");

        // 2. Exhausts immediate retries -> emits DelayedRedelivery NACK with DelaySeconds = 5 (redeliveryAttempt 0)
        ClientEndpointRegistration epDelayed = config.Endpoints.Single(static e => e.EndpointName == "retry-to-delayed");
        DeliverySettlementRequest delayedNack = await dispatcher.DispatchAsync(epDelayed, baseDelivery, TestContext.CancellationToken);
        Assert.IsFalse(delayedNack.IsAck);
        Assert.AreEqual(ClientNackAction.DelayedRedelivery, delayedNack.NackAction);
        Assert.AreEqual(5, delayedNack.DelaySeconds);
        Assert.AreEqual(2, delayedNack.RetryAttempts);

        // Once redeliveryAttempt == 2 (all delayed intervals exhausted) -> emits DeadLetter(RetryExhausted)
        var exhaustedDelivery = baseDelivery with
        {
            BrokerInfo = baseDelivery.BrokerInfo with { RedeliveryAttempt = 2 },
        };
        DeliverySettlementRequest exhaustedDlq = await dispatcher.DispatchAsync(epDelayed, exhaustedDelivery, TestContext.CancellationToken);
        Assert.IsFalse(exhaustedDlq.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, exhaustedDlq.NackAction);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, exhaustedDlq.DeadLetterReason);

        // 3. Ignored exception bypasses BOTH immediate and delayed retries straight to DeadLetter(NonRetryableException)
        ClientEndpointRegistration epIgnore = config.Endpoints.Single(static e => e.EndpointName == "ignore-to-dlq");
        DeliverySettlementRequest ignoredDlq = await dispatcher.DispatchAsync(epIgnore, baseDelivery, TestContext.CancellationToken);
        Assert.IsFalse(ignoredDlq.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, ignoredDlq.NackAction);
        Assert.AreEqual(DeadLetterReason.NonRetryableException, ignoredDlq.DeadLetterReason);
        Assert.AreEqual(0, ignoredDlq.RetryAttempts);
    }

    [TestMethod]
    public void PoisonMessageGuardTracksRollbacksDeadlocksAndEnforcesBoundedLruCapacity()
    {
        var guard = new PoisonMessageGuard(maxEntries: 3, deadlockThreshold: 4);
        Guid h1 = Guid.NewGuid();
        Guid h2 = Guid.NewGuid();
        Guid h3 = Guid.NewGuid();
        Guid h4 = Guid.NewGuid();

        // Standard rollback threshold = 3
        Assert.AreEqual(1, guard.RecordFailure(h1, 1, isDeadlock: false, "crash-1"));
        Assert.IsFalse(guard.ShouldQuarantine(h1, 1, rollbackThreshold: 3, out _, out _));
        Assert.AreEqual(2, guard.RecordFailure(h1, 1, isDeadlock: false, "crash-2"));
        Assert.IsFalse(guard.ShouldQuarantine(h1, 1, rollbackThreshold: 3, out _, out _));
        Assert.AreEqual(3, guard.RecordFailure(h1, 1, isDeadlock: false, "crash-3"));
        Assert.IsTrue(guard.ShouldQuarantine(h1, 1, rollbackThreshold: 3, out int count, out string? reason));
        Assert.AreEqual(3, count);
        Assert.AreEqual("crash-3", reason);

        // Separate deadlock counter requires 4 consecutive deadlocks
        for (int i = 1; i <= 3; i++)
        {
            Assert.AreEqual(i, guard.RecordFailure(h2, 10, isDeadlock: true, "deadlock"));
            Assert.IsFalse(guard.ShouldQuarantine(h2, 10, rollbackThreshold: 3, out _, out _));
        }

        Assert.AreEqual(4, guard.RecordFailure(h2, 10, isDeadlock: true, "deadlock-4"));
        Assert.IsTrue(guard.ShouldQuarantine(h2, 10, rollbackThreshold: 3, out int dlCount, out _));
        Assert.AreEqual(4, dlCount);

        // Bounded LRU evicts oldest entry when capacity (3) is exceeded
        guard.RecordFailure(h3, 1);
        Assert.AreEqual(3, guard.Count);
        guard.RecordFailure(h4, 1); // evicts h1 (least recently used)
        Assert.AreEqual(3, guard.Count);
        Assert.IsFalse(guard.ShouldQuarantine(h1, 1, rollbackThreshold: 3, out _, out _));

        // Clear removes entry cleanly
        guard.Clear(h2, 10);
        Assert.AreEqual(2, guard.Count);
    }

    [MessageType("urn:message:rel9:retry-item:v1")]
    private sealed record RetryItem(string Id);

    private sealed class AttemptTracker
    {
        public List<int> SeenRetryAttempts { get; } = [];
    }

    private sealed class SucceedOnThirdAttemptConsumer(AttemptTracker tracker) : IConsumer<RetryItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RetryItem> context, CancellationToken cancellationToken = default)
        {
            tracker.SeenRetryAttempts.Add(context.BrokerInfo.RetryAttempt);
            ISendEndpoint ep = await context.GetSendEndpointAsync("downstream", cancellationToken);
            await ep.SendAsync(new RetryItem($"DOWN-{context.BrokerInfo.RetryAttempt}"), cancellationToken);

            if (context.BrokerInfo.RetryAttempt < 2)
            {
                throw new InvalidOperationException($"Transient failure on attempt {context.BrokerInfo.RetryAttempt}.");
            }
        }
    }

    private sealed class AlwaysTransientFailConsumer : IConsumer<RetryItem>
    {
        public Task ConsumeAsync(ConsumeContext<RetryItem> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Downstream unavailable.");
    }

    private sealed class ArgumentFailConsumer : IConsumer<RetryItem>
    {
        public Task ConsumeAsync(ConsumeContext<RetryItem> context, CancellationToken cancellationToken = default) =>
            throw new ArgumentException("Permanent validation failure.");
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
            throw new NotImplementedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotImplementedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
