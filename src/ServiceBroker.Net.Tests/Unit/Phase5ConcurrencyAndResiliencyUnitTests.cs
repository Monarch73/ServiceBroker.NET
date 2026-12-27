using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Phase 5 unit tests covering <c>UT-04</c> (<c>XxHash32</c> partition key hashing &amp; distribution skew),
/// <c>UT-08</c> (SQL connection pool guardrails, MARS rejection, password scrubbing), and
/// <c>UT-06</c> (SQL transient classification, exponential backoff bounds, and Client gRPC reconnect replay).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase5ConcurrencyAndResiliencyUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void XxHash32MatchesCanonicalReferenceVectorsAndIsDeterministic()
    {
        // Canonical xxHash32 reference vectors (seed = 0)
        Assert.AreEqual(0x02CC5D05U, PartitionKeyHasher.HashToUInt32(string.Empty));
        Assert.AreEqual(0x550D7456U, PartitionKeyHasher.HashToUInt32("a"));
        Assert.AreEqual(0x32D153FFU, PartitionKeyHasher.HashToUInt32("abc"));
        Assert.AreEqual(0x7C948494U, PartitionKeyHasher.HashToUInt32("message digest"));
        Assert.AreEqual(0x63A14D5FU, PartitionKeyHasher.HashToUInt32("abcdefghijklmnopqrstuvwxyz"));

        // Long key (> 256 UTF-8 bytes) exercises heap path deterministically
        string longKey = new string('k', 400) + "-üñîçødé";
        uint first = PartitionKeyHasher.HashToUInt32(longKey);
        uint second = PartitionKeyHasher.HashToUInt32(longKey);
        Assert.AreEqual(first, second);

        int slot1 = PartitionKeyHasher.ComputeSlot("order-42", 16);
        int slot2 = PartitionKeyHasher.ComputeSlot("order-42", 16);
        Assert.AreEqual(slot1, slot2);
        Assert.IsTrue(slot1 is >= 0 and < 16);

        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => PartitionKeyHasher.ComputeSlot("order-42", 0));
    }

    [TestMethod]
    public void PartitionKeyHasherDistributes10000KeysWithLessThan15PercentMaxBucketSkew()
    {
        // UT-04: 10,000 keys across 16 buckets must have < 15% max bucket skew
        const int keyCount = 10_000;
        const int poolSize = 16;
        int[] buckets = new int[poolSize];

        for (int i = 0; i < keyCount; i++)
        {
            int slot = PartitionKeyHasher.ComputeSlot($"order-{i:D6}", poolSize);
            buckets[slot]++;
        }

        double expectedPerBucket = (double)keyCount / poolSize;
        double maxSkew = buckets.Max(count => Math.Abs(count - expectedPerBucket) / expectedPerBucket);

        Assert.IsLessThan(
            0.15,
            maxSkew,
            $"Max bucket skew was {maxSkew:P2}, exceeding the 15% threshold (UT-04).");
    }

    [TestMethod]
    public void ConnectionPoolGuardEnforcesPoolStarvationMarsWarningAndPasswordRedaction()
    {
        // UT-08: Pool starvation fails fast without leaking password
        var starvingEx = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => ConnectionPoolGuard.Validate(
                "Server=sql.internal;Database=OrdersDb;User Id=sa;Password=TopSecret!99;Max Pool Size=20;",
                maxTotalSqlReceiveWorkers: 17)); // 17 + 3 reserved = 20 >= 20
        Assert.DoesNotContain("TopSecret!99", starvingEx.Message, StringComparison.Ordinal);
        Assert.Contains("Max Pool Size", starvingEx.Message, StringComparison.Ordinal);

        // MARS enabled must be rejected
        var marsEx = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => ConnectionPoolGuard.Validate(
                "Server=sql.internal;Database=OrdersDb;User Id=sa;Password=TopSecret!99;MultipleActiveResultSets=True;",
                maxTotalSqlReceiveWorkers: 10));
        Assert.DoesNotContain("TopSecret!99", marsEx.Message, StringComparison.Ordinal);
        Assert.Contains("MultipleActiveResultSets", marsEx.Message, StringComparison.Ordinal);

        // > 70% pool utilization logs a Warning
        var captureLogger = new ListLogger();
        ConnectionPoolGuard.Validate(
            "Server=sql.internal;Database=OrdersDb;Max Pool Size=100;",
            maxTotalSqlReceiveWorkers: 70, // 70 + 3 = 73 > 70%
            captureLogger);
        Assert.IsTrue(captureLogger.Entries.Any(e => e.Level == LogLevel.Warning && e.EventId == 1004));

        // Healthy default (64 + 3 = 67 <= 70%) emits zero warnings
        captureLogger.Entries.Clear();
        ConnectionPoolGuard.Validate(
            "Server=sql.internal;Database=OrdersDb;Max Pool Size=100;",
            maxTotalSqlReceiveWorkers: 64,
            captureLogger);
        Assert.AreEqual(0, captureLogger.Entries.Count);

        // Non-positive worker budget rejected directly by ConnectionPoolGuard
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ConnectionPoolGuard.Validate("Server=sql.internal;Database=OrdersDb;", maxTotalSqlReceiveWorkers: 0));

        // Bounds checks on Phase 5 options consolidated in SqlServerTransportOptionsValidator
        var validator = new SqlServerTransportOptionsValidator();
        const string validConnectionString = "Server=sql.internal;Database=OrdersDb;";
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions { ConnectionString = validConnectionString, DialogPoolSize = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions { ConnectionString = validConnectionString, DialogPoolSize = 257 }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions { ConnectionString = validConnectionString, MaxDialogAge = TimeSpan.Zero }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions { ConnectionString = validConnectionString, MaxMessagesPerDialog = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions { ConnectionString = validConnectionString, MaxTotalSqlReceiveWorkers = 0 }).Failed);
    }

    [TestMethod]
    public void SqlTransientDetectorAndBackoffCalculatorsClassifyAndBoundDelaysCorrectly()
    {
        // Dialog-state errors (ADR-003)
        Assert.IsTrue(SqlTransientErrorDetector.IsDialogStateError(8426));
        Assert.IsTrue(SqlTransientErrorDetector.IsDialogStateError(8429));
        Assert.IsTrue(SqlTransientErrorDetector.IsDialogStateError(8462));
        Assert.IsFalse(SqlTransientErrorDetector.IsDialogStateError(1205));

        // Transient SQL error numbers (SPEC-08 §7.1)
        int[] transientNumbers = [-2, -1, 2, 53, 64, 233, 921, 924, 926, 952, 1205, 3906, 10053, 10054, 10060, 40197, 40501, 40613, 49918];
        foreach (int number in transientNumbers)
        {
            Assert.IsTrue(SqlTransientErrorDetector.IsTransientErrorNumber(number), $"Expected {number} to be transient.");
        }

        Assert.IsFalse(SqlTransientErrorDetector.IsTransientErrorNumber(2627)); // PK violation
        Assert.IsFalse(SqlTransientErrorDetector.IsTransientErrorNumber(9617)); // Queue disabled

        // Deadlock backoff bounded to 50ms..500ms
        Assert.AreEqual(TimeSpan.FromMilliseconds(50), SqlTransientErrorDetector.ComputeBackoffDelay(0, TimeSpan.FromMilliseconds(500), TimeSpan.FromSeconds(30), isDeadlock: true, randomSample: 0.0));
        Assert.AreEqual(TimeSpan.FromMilliseconds(500), SqlTransientErrorDetector.ComputeBackoffDelay(0, TimeSpan.FromMilliseconds(500), TimeSpan.FromSeconds(30), isDeadlock: true, randomSample: 1.0));

        // Exponential backoff capped at maxDelay (30s)
        TimeSpan min = TimeSpan.FromMilliseconds(500);
        TimeSpan max = TimeSpan.FromSeconds(30);
        Assert.AreEqual(min, SqlTransientErrorDetector.ComputeBackoffDelay(0, min, max, isDeadlock: false, randomSample: 1.0));
        Assert.AreEqual(TimeSpan.FromSeconds(1), SqlTransientErrorDetector.ComputeBackoffDelay(1, min, max, isDeadlock: false, randomSample: 1.0));
        Assert.AreEqual(max, SqlTransientErrorDetector.ComputeBackoffDelay(10, min, max, isDeadlock: false, randomSample: 1.0));

        // Client reconnect backoff bounded within minDelay..maxDelay
        Assert.AreEqual(min, ClientReconnectBackoff.ComputeDelay(0, min, max, randomSample: 0.0));
        Assert.AreEqual(TimeSpan.FromSeconds(2), ClientReconnectBackoff.ComputeDelay(2, min, max, randomSample: 1.0));
        Assert.AreEqual(max, ClientReconnectBackoff.ComputeDelay(15, min, max, randomSample: 1.0));
    }

    [TestMethod]
    public async Task ClientHostedServiceAutoReconnectsAndReplaysRegisterEndpointAfterOutage()
    {
        // UT-06 (reconnect portion): simulates gRPC stream drop + transient RegisterEndpoint failure -> auto-reconnect & resume
        var deliveredOrders = new ConcurrentQueue<string>();
        var fakeTransport = new ReconnectingFakeTransport();

        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton(deliveredOrders);
        services.AddSingleton<IBrokerGrpcTransport>(fakeTransport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "reconnect-unit-client";
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(15);
                opt.ReconnectMaxDelay = TimeSpan.FromMilliseconds(50);
            });
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<ReconnectCaptureConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();
        ServiceBrokerClientHostedService hostedService = provider
            .GetServices<Microsoft.Extensions.Hosting.IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();
        IEndpointStreamStateProvider stateProvider = provider.GetRequiredService<IEndpointStreamStateProvider>();

        await hostedService.StartAsync(TestContext.CancellationToken);
        try
        {
            Assert.AreEqual(EndpointStreamState.Connected, stateProvider.GetEndpointState("orders"));
            Assert.AreEqual(1, fakeTransport.RegisterCalls);

            // Simulate server dropping stream #1 and rejecting first reconnect attempt transiently
            fakeTransport.FailNextRegisterAttempts = 1;
            fakeTransport.ActiveStream!.FailStream(new IOException("Simulated gRPC HTTP/2 connection reset."));

            // Wait for automatic reconnect to succeed (stream #2 opened)
            await fakeTransport.SecondStreamOpened.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            DateTimeOffset connectDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
            while (stateProvider.GetEndpointState("orders") != EndpointStreamState.Connected && DateTimeOffset.UtcNow < connectDeadline)
            {
                await Task.Delay(10, TestContext.CancellationToken);
            }

            Assert.AreEqual(EndpointStreamState.Connected, stateProvider.GetEndpointState("orders"));
            Assert.IsGreaterThanOrEqualTo(3, fakeTransport.RegisterCalls, "Expected initial register + 1 failed retry + 1 successful replay.");

            // Deliver a message on the newly reconnected stream and verify ACK + consumer execution
            ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(
                ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new ReconnectOrder("ORD-RECOVERED"), registry, "app"));
            fakeTransport.ActiveStream!.PushDelivery(new ReceivedClientDelivery(
                "del-recovered",
                payload,
                new ServiceBrokerReceiveInfo("del-recovered", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
                false));

            DeliverySettlementRequest ack = await fakeTransport.ActiveStream.WaitNextSettlementAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.IsTrue(ack.IsAck);
            Assert.IsTrue(deliveredOrders.TryDequeue(out string? captured));
            Assert.AreEqual("ORD-RECOVERED", captured);
        }
        finally
        {
            await hostedService.StopAsync(CancellationToken.None);
        }

        Assert.AreEqual(EndpointStreamState.Stopped, stateProvider.GetEndpointState("orders"));
    }

    [MessageType("urn:message:unit:reconnect-order:v1")]
    private sealed record ReconnectOrder(string OrderId);

    private sealed class ReconnectCaptureConsumer(ConcurrentQueue<string> delivered) : IConsumer<ReconnectOrder>
    {
        public Task ConsumeAsync(ConsumeContext<ReconnectOrder> context, CancellationToken cancellationToken = default)
        {
            delivered.Enqueue(context.Message.OrderId);
            return Task.CompletedTask;
        }
    }

    private sealed class ListLogger : ILogger
    {
        public List<(LogLevel Level, int EventId, string Message)> Entries { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Add((logLevel, eventId.Id, formatter(state, exception)));
    }

    private sealed class ReconnectingFakeTransport : IBrokerGrpcTransport
    {
        private readonly TaskCompletionSource _secondStreamTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _registerCalls;
        private int _openCalls;

        public int RegisterCalls => Volatile.Read(ref _registerCalls);
        public int FailNextRegisterAttempts { get; set; }
        public FakeConsumeStream? ActiveStream { get; private set; }
        public Task SecondStreamOpened => _secondStreamTcs.Task;

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _registerCalls);
            if (FailNextRegisterAttempts > 0)
            {
                FailNextRegisterAttempts--;
                throw new BrokerUnavailableException("Simulated broker restart in progress.");
            }

            return Task.CompletedTask;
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
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<BrokerRequestTransportResponse> RequestAsync(
            string? destinationEndpoint,
            Guid requestMessageId,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            throw new NotImplementedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default)
        {
            var stream = new FakeConsumeStream();
            ActiveStream = stream;
            if (Interlocked.Increment(ref _openCalls) >= 2)
            {
                _secondStreamTcs.TrySetResult();
            }

            return Task.FromResult<IBrokerConsumeStream>(stream);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeConsumeStream : IBrokerConsumeStream
    {
        private readonly Channel<ReceivedClientDelivery> _deliveries = Channel.CreateUnbounded<ReceivedClientDelivery>();
        private readonly Channel<DeliverySettlementRequest> _settlements = Channel.CreateUnbounded<DeliverySettlementRequest>();

        public void PushDelivery(ReceivedClientDelivery delivery) => _deliveries.Writer.TryWrite(delivery);

        public void FailStream(Exception ex) => _deliveries.Writer.TryComplete(ex);

        public async Task<DeliverySettlementRequest> WaitNextSettlementAsync(TimeSpan timeout, CancellationToken ct) =>
            await _settlements.Reader.ReadAsync(ct).AsTask().WaitAsync(timeout, ct);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ReceivedClientDelivery delivery in _deliveries.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return new ConsumeServerEvent(ConsumeServerEventKind.Delivery, Delivery: delivery);
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            _settlements.Writer.TryWrite(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            _deliveries.Writer.TryComplete();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            _deliveries.Writer.TryComplete();
            return ValueTask.CompletedTask;
        }
    }
}
