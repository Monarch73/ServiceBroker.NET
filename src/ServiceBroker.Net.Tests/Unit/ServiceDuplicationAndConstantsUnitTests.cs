using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 2A Service deduplication extractions, centralized constants/EventIds,
/// and additive <see cref="SqlServerTransportOptions"/> / <see cref="ManagementOptions"/> validation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceDuplicationAndConstantsUnitTests
{
    private const string ValidConnectionString =
        "Server=localhost;Database=sb_unit_tests;Integrated Security=true;TrustServerCertificate=true;";

    private static readonly string[] ExpectedPostCommitSequence = ["process:1", "commit", "postCommit"];
    private static readonly int[] ExpectedFourThousandEventIds = [4001, 4002, 4003, 4004, 4005, 4006, 4007, 4008, 4010, 4011, 4012, 4013, 4014, 4015, 4016, 4017, 4018];
    private static readonly int[] ExpectedUpperRetryDelays = [1, 2, 4, 8, 16, 30, 30];
    private static readonly int[] ExpectedLowerRetryDelays = [1, 2, 3, 6, 12, 23, 23];
    private static readonly int[] ExpectedClampedRetryDelays = [1, 2, 2, 2];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void RequestFaultEnvelopeFactory_CreateBytes_ScrubsSecretsTruncatesAndMatchesGrpcFault()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var timeProvider = new FixedTimeProvider(new DateTimeOffset(2026, 12, 9, 12, 0, 0, TimeSpan.Zero));
        Guid requestMessageId = Guid.CreateVersion7();
        Guid correlationId = Guid.CreateVersion7();
        Guid conversationId = Guid.CreateVersion7();

        var requestEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = requestMessageId,
            MessageType = "urn:message:orders:create:v1",
            MessageTypes = ["urn:message:orders:create:v1"],
            SentAt = timeProvider.GetUtcNow(),
            SourceService = "//servicebroker.net/services/broker/reply/r1",
            ResponseService = "//servicebroker.net/services/broker/reply/r1",
            ConversationId = conversationId,
            CorrelationId = correlationId,
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new TestRequest("abc"), typeof(TestRequest)),
        };

        string longSecretFault = "Password=TopSecretPassword123;Bearer abc.def.ghi " + new string('Z', 3_000);

        ReadOnlyMemory<byte> factoryBytes = RequestFaultEnvelopeFactory.CreateBytes(
            serializer,
            timeProvider,
            requestEnvelope,
            "//servicebroker.net/services/orders",
            requestMessageId,
            exceptionType: null,
            faultMessage: longSecretFault,
            errorCode: "E_TOO_LONG");

        MessageEnvelope factoryEnvelope = serializer.DeserializeEnvelope(factoryBytes);
        Assert.AreEqual(RequestFaultPayload.MessageTypeUrn, factoryEnvelope.MessageType);
        Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Fault, factoryEnvelope.Headers[ServiceBrokerHeaders.MessageKind]);
        Assert.AreEqual(typeof(InvalidOperationException).FullName, factoryEnvelope.Headers[ServiceBrokerHeaders.FaultExceptionType]);
        Assert.AreEqual(correlationId, factoryEnvelope.CorrelationId);
        Assert.AreEqual(requestMessageId, factoryEnvelope.CausationId);
        Assert.AreEqual(conversationId, factoryEnvelope.ConversationId);

        string headerMessage = factoryEnvelope.Headers[ServiceBrokerHeaders.FaultMessage];
        Assert.AreEqual(FaultMetadata.MaxFaultMessageLength, headerMessage.Length);
        Assert.DoesNotContain("TopSecretPassword123", headerMessage, StringComparison.Ordinal);
        Assert.Contains(SensitiveDataRedactor.RedactedPlaceholder, headerMessage, StringComparison.Ordinal);

        var payload = (RequestFaultPayload)serializer.DeserializePayload(factoryEnvelope.Payload, typeof(RequestFaultPayload));
        Assert.AreEqual(headerMessage, payload.Message);
        Assert.AreEqual("E_TOO_LONG", payload.ErrorCode);

        // Fallback defaults when exception type and message are blank
        ReadOnlyMemory<byte> fallbackBytes = RequestFaultEnvelopeFactory.CreateBytes(
            serializer,
            timeProvider,
            requestEnvelope,
            "//servicebroker.net/services/orders",
            requestMessageId,
            exceptionType: "   ",
            faultMessage: "",
            errorCode: null);
        MessageEnvelope fallbackEnvelope = serializer.DeserializeEnvelope(fallbackBytes);
        Assert.AreEqual(typeof(InvalidOperationException).FullName, fallbackEnvelope.Headers[ServiceBrokerHeaders.FaultExceptionType]);
        Assert.IsFalse(string.IsNullOrWhiteSpace(fallbackEnvelope.Headers[ServiceBrokerHeaders.FaultMessage]));
    }

    [TestMethod]
    public async Task SqlQueueReceiveLoop_RunAsync_ExecutesPostCommitCallbacksStrictlyAfterCommit()
    {
        var events = new List<string>();
        using var cts = new CancellationTokenSource();
        int iteration = 0;

        var transactionFactory = new FakeBrokerTransactionFactory(
            onCommit: () => events.Add("commit"));
        var transport = new FakeReceiveTransport(_ =>
        {
            iteration++;
            if (iteration > 1)
            {
                cts.Cancel();
                return [];
            }

            return
            [
                new ReceivedBrokerMessage(
                    Guid.NewGuid(),
                    Guid.NewGuid(),
                    1,
                    "urn:message:test:v1",
                    "{}"u8.ToArray(),
                    "//servicebroker.net/services/test",
                    "//servicebroker.net/v1/contracts/messaging",
                    1),
            ];
        });
        var options = new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(1),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(5),
        };

        await SqlQueueReceiveLoop.RunAsync(
            transactionFactory,
            transport,
            options,
            schemaName: "sb",
            queueName: "q_test",
            logger: NullLogger.Instance,
            timeProvider: TimeProvider.System,
            logRecovered: static _ => { },
            logError: static (_, _, _) => { },
            processBatchAsync: (_, batch, postCommitActions, _) =>
            {
                events.Add($"process:{batch.Count}");
                postCommitActions.Add(() =>
                {
                    events.Add("postCommit");
                    cts.Cancel();
                });
                return Task.CompletedTask;
            },
            stoppingToken: cts.Token);

        CollectionAssert.AreEqual(ExpectedPostCommitSequence, events);
    }

    [TestMethod]
    public async Task SqlQueueReceiveLoop_RunAsync_SkipsPostCommitOnFailureAndRecoversWithBackoff()
    {
        var postCommitRan = false;
        var clearPoolCalled = false;
        var loggedErrors = new List<int>();
        var recoveredCount = 0;
        int attempt = 0;
        using var cts = new CancellationTokenSource();
        var timeProvider = new ImmediateDelayTimeProvider();

        var transactionFactory = new FakeBrokerTransactionFactory(
            onCommit: () =>
            {
                if (attempt == 1)
                {
                    throw new InvalidOperationException("Simulated commit failure");
                }
            },
            onClearPool: _ => clearPoolCalled = true);
        var transport = new FakeReceiveTransport(_ =>
        {
            attempt++;
            if (attempt == 1)
            {
                return
                [
                    new ReceivedBrokerMessage(
                        Guid.NewGuid(),
                        Guid.NewGuid(),
                        1,
                        "urn:message:test:v1",
                        "{}"u8.ToArray(),
                        "//servicebroker.net/services/test",
                        "//servicebroker.net/v1/contracts/messaging",
                        1),
                ];
            }

            return [];
        });
        var options = new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(500),
        };

        await SqlQueueReceiveLoop.RunAsync(
            transactionFactory,
            transport,
            options,
            schemaName: "sb",
            queueName: "q_test",
            logger: NullLogger.Instance,
            timeProvider: timeProvider,
            logRecovered: _ => recoveredCount++,
            logError: (_, delayMs, _) => loggedErrors.Add(delayMs),
            processBatchAsync: (_, _, postCommitActions, _) =>
            {
                if (attempt == 1)
                {
                    postCommitActions.Add(() => postCommitRan = true);
                }
                else
                {
                    cts.Cancel();
                }

                return Task.CompletedTask;
            },
            stoppingToken: cts.Token);

        Assert.IsFalse(postCommitRan, "postCommitActions must NOT execute when transaction commit fails.");
        Assert.IsTrue(clearPoolCalled, "ClearPoolOnTransientError should be invoked on non-cancellation failures.");
        Assert.AreEqual(1, loggedErrors.Count);
        Assert.IsGreaterThanOrEqualTo(50, loggedErrors[0]);
        Assert.AreEqual(1, recoveredCount);
    }

    [TestMethod]
    public async Task SqlQueueReceiveLoop_RunAsync_DoesNotResetBackoffWhenProcessBatchFailsRepeatedly()
    {
        var loggedErrors = new List<int>();
        var recoveredCount = 0;
        var recoveredDuringFailure = false;
        int attempt = 0;
        using var cts = new CancellationTokenSource();
        var timeProvider = new ImmediateDelayTimeProvider();

        var transactionFactory = new FakeBrokerTransactionFactory(onCommit: static () => { });
        var transport = new FakeReceiveTransport(_ =>
        [
            new ReceivedBrokerMessage(
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                "urn:message:test:v1",
                "{}"u8.ToArray(),
                "//servicebroker.net/services/test",
                "//servicebroker.net/v1/contracts/messaging",
                1),
        ]);
        var options = new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(10),
            SqlReconnectMaxDelay = TimeSpan.FromSeconds(10),
        };

        await SqlQueueReceiveLoop.RunAsync(
            transactionFactory,
            transport,
            options,
            schemaName: "sb",
            queueName: "q_test",
            logger: NullLogger.Instance,
            timeProvider: timeProvider,
            logRecovered: _ =>
            {
                if (attempt <= 10)
                {
                    recoveredDuringFailure = true;
                }

                recoveredCount++;
            },
            logError: (_, delayMs, _) => loggedErrors.Add(delayMs),
            processBatchAsync: (_, _, postCommitActions, _) =>
            {
                attempt++;
                if (attempt <= 10)
                {
                    throw new InvalidOperationException($"Simulated processing failure #{attempt}");
                }

                postCommitActions.Add(() => cts.Cancel());
                return Task.CompletedTask;
            },
            stoppingToken: cts.Token);

        Assert.IsFalse(recoveredDuringFailure, "logRecovered must NOT fire before transaction commit succeeds.");
        Assert.HasCount(10, loggedErrors);
        Assert.IsGreaterThan(10, loggedErrors.Max(), "Backoff delay must grow across consecutive processing failures.");
        Assert.AreEqual(1, recoveredCount);
    }

    [TestMethod]
    public void TimerDispatchRetryTracker_ComputeRetryDelaySeconds_GrowsMonotonicallyAndBoundsEntries()
    {
        TimeSpan minDelay = TimeSpan.FromMilliseconds(500);
        TimeSpan maxDelay = TimeSpan.FromSeconds(30);

        int[] upperDelays = [.. Enumerable.Range(0, 7).Select(i =>
            TimerDispatchRetryTracker.ComputeRetryDelaySeconds(i, minDelay, maxDelay, isDeadlock: false, randomSample: 1.0))];
        CollectionAssert.AreEqual(ExpectedUpperRetryDelays, upperDelays);

        int[] lowerDelays = [.. Enumerable.Range(0, 7).Select(i =>
            TimerDispatchRetryTracker.ComputeRetryDelaySeconds(i, minDelay, maxDelay, isDeadlock: false, randomSample: 0.0))];
        CollectionAssert.AreEqual(ExpectedLowerRetryDelays, lowerDelays);

        int[] clampedDelays = [.. Enumerable.Range(0, 4).Select(i =>
            TimerDispatchRetryTracker.ComputeRetryDelaySeconds(i, minDelay, TimeSpan.FromSeconds(2), isDeadlock: false, randomSample: 1.0))];
        CollectionAssert.AreEqual(ExpectedClampedRetryDelays, clampedDelays);

        Assert.AreEqual(1, TimerDispatchRetryTracker.ComputeRetryDelaySeconds(5, minDelay, maxDelay, isDeadlock: true, randomSample: 1.0));

        var tracker = new TimerDispatchRetryTracker();
        DateTimeOffset now = new(2026, 12, 28, 1, 0, 0, TimeSpan.Zero);
        for (int i = 0; i < 4200; i++)
        {
            tracker.RecordFailure(Guid.NewGuid(), 1, now.AddMilliseconds(i));
        }

        Assert.IsLessThanOrEqualTo(4096, tracker.TrackedCount);
    }

    [TestMethod]
    public void TopologyModel_NamingAndParsingHelpers_ProduceAndParseCanonicalIdentifiers()
    {
        Assert.AreEqual("q_billing_v2", TopologyModel.FormatEndpointQueueName("billing-v2"));
        Assert.AreEqual("q_billing_v2_dlq", TopologyModel.FormatEndpointDeadLetterQueueName("billing-v2"));
        Assert.AreEqual("//servicebroker.net/services/billing-v2", TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "billing-v2"));
        Assert.AreEqual("//servicebroker.net/services/billing-v2/dlq", TopologyModel.FormatEndpointDeadLetterServiceUri("//servicebroker.net", "billing-v2"));
        Assert.AreEqual("q_reply_node_1", TopologyModel.FormatReplyQueueName("node-1"));
        Assert.AreEqual("//servicebroker.net/services/broker/reply/node-1", TopologyModel.FormatReplyServiceUri("//servicebroker.net", "broker", "node-1"));
        Assert.AreEqual("q_broker_bus", TopologyModel.FormatBusQueueName("broker"));
        Assert.AreEqual("//servicebroker.net/services/broker/bus", TopologyModel.FormatBusServiceUri("//servicebroker.net", "broker"));

        EndpointTopologyModel epModel = TopologyModel.BuildEndpointModel("//servicebroker.net", "orders", enableNativePoisonMessageHandling: false);
        Assert.AreEqual("orders", epModel.EndpointName);
        Assert.AreEqual("q_orders", epModel.QueueName);
        Assert.AreEqual("//servicebroker.net/services/orders", epModel.ServiceUri);
        Assert.AreEqual("q_orders_dlq", epModel.DeadLetterQueueName);
        Assert.AreEqual("//servicebroker.net/services/orders/dlq", epModel.DeadLetterServiceUri);
        Assert.IsFalse(epModel.EnableNativePoisonMessageHandling);

        Assert.IsTrue(TopologyModel.IsDeadLetterQueueName("q_orders_dlq"));
        Assert.IsFalse(TopologyModel.IsDeadLetterQueueName("q_orders"));
        Assert.IsTrue(TopologyModel.IsReplyQueueName("q_reply_abc"));
        Assert.IsFalse(TopologyModel.IsReplyQueueName("q_orders"));

        Assert.AreEqual("billing_v2", TopologyModel.ExtractEndpointNameFromServiceOrQueue("q_billing_v2_dlq", "//servicebroker.net/services/billing_v2/dlq", "//servicebroker.net"));
        Assert.AreEqual("billing_v2", TopologyModel.ExtractEndpointNameFromServiceOrQueue("q_billing_v2", null, "//servicebroker.net"));

        Assert.IsTrue(TopologyModel.TryExtractEndpointSlugFromServiceUri("//servicebroker.net/services/payments", out string? slug));
        Assert.AreEqual("payments", slug);
        Assert.IsFalse(TopologyModel.TryExtractEndpointSlugFromServiceUri("payments", out string? missingSlug));
        Assert.IsNull(missingSlug);
    }

    [TestMethod]
    public void SqlServerTransportOptionsValidator_ValidatesDefaultsAndNewAdditiveBounds()
    {
        var validator = new SqlServerTransportOptionsValidator();

        SqlServerTransportOptions valid = new() { ConnectionString = ValidConnectionString };
        Assert.IsTrue(validator.Validate(null, valid).Succeeded);
        Assert.AreEqual(TimeSpan.FromSeconds(30), valid.DefaultRequestTimeout);
        Assert.AreEqual(10, valid.SystemWorkerReceiveBatchSize);
        Assert.AreEqual(3, valid.DefaultPoisonRollbackThreshold);
        Assert.AreEqual(256, valid.MaxClientCreditsPerStream);

        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            DefaultRequestTimeout = TimeSpan.Zero,
        }).Failed);

        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            SystemWorkerReceiveBatchSize = 0,
        }).Failed);

        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            SystemWorkerReceiveBatchSize = SqlServiceBrokerTransport.MaxReceiveBatchSize + 1,
        }).Failed);

        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            DefaultPoisonRollbackThreshold = 0,
        }).Failed);

        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            DefaultPoisonRollbackThreshold = 5,
        }).Failed);

        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            MaxClientCreditsPerStream = 0,
        }).Failed);
    }

    [TestMethod]
    public void ManagementOptionsValidator_ValidatesDefaultsBoundsAndValidateOnStartRegistration()
    {
        var validator = new ManagementOptionsValidator();
        var defaults = new ManagementOptions();

        Assert.AreEqual(50, defaults.DefaultDeadLetterPeekCount);
        Assert.AreEqual(500, defaults.MaxDeadLetterPeekCount);
        Assert.AreEqual(500, defaults.MaxDeadLetterReplayCount);
        Assert.AreEqual(5_000, defaults.MaxDeadLetterPurgeCount);
        Assert.AreEqual(500, defaults.MaxDialogCleanupCount);
        Assert.AreEqual(50, defaults.MaxTransmissionQueueErrorsCount);
        Assert.IsTrue(validator.Validate(null, defaults).Succeeded);

        Assert.IsTrue(validator.Validate(null, new ManagementOptions { DefaultDeadLetterPeekCount = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions { MaxDeadLetterPeekCount = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions { DefaultDeadLetterPeekCount = 501, MaxDeadLetterPeekCount = 500 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions { MaxDeadLetterReplayCount = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions { MaxDeadLetterPurgeCount = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions { MaxDialogCleanupCount = 0 }).Failed);
        Assert.IsTrue(validator.Validate(null, new ManagementOptions { MaxTransmissionQueueErrorsCount = 0 }).Failed);

        // Verify AddServiceBrokerService wires ManagementOptionsValidator into DI options validation
        var services = new ServiceCollection();
        services.AddServiceBrokerService(
            transport => transport.ConnectionString = ValidConnectionString,
            mgmt =>
            {
                mgmt.DefaultDeadLetterPeekCount = 600;
                mgmt.MaxDeadLetterPeekCount = 500;
            });

        using ServiceProvider provider = services.BuildServiceProvider();
        Assert.ThrowsExactly<OptionsValidationException>(() => provider.GetRequiredService<IOptions<ManagementOptions>>().Value);
    }

    [TestMethod]
    public void ServiceBrokerLogEventIds_HasUniqueEventIdsAndPreservesContractedIds()
    {
        FieldInfo[] fields = typeof(ServiceBrokerLogEventIds)
            .GetFields(BindingFlags.Public | BindingFlags.Static | BindingFlags.FlattenHierarchy)
            .Where(static f => f.IsLiteral && f.FieldType == typeof(int))
            .ToArray();

        Assert.IsNotEmpty(fields);

        var values = fields.Select(static f => (Name: f.Name, Value: (int)f.GetRawConstantValue()!)).ToList();
        var distinctValues = values.Select(static v => v.Value).Distinct().ToList();

        Assert.AreEqual(
            values.Count,
            distinctValues.Count,
            $"Duplicate EventId(s) detected in ServiceBrokerLogEventIds: {string.Join(", ", values.GroupBy(v => v.Value).Where(g => g.Count() > 1).Select(g => $"{g.Key}=[{string.Join(",", g.Select(x => x.Name))}]"))}");

        // Preserved test-asserted IDs
        Assert.AreEqual(1001, ServiceBrokerLogEventIds.BusStarted);
        Assert.AreEqual(1002, ServiceBrokerLogEventIds.ClientStreamConnected);
        Assert.AreEqual(1004, ServiceBrokerLogEventIds.PoolUtilizationWarning);
        Assert.AreEqual(5001, ServiceBrokerLogEventIds.QueueDisabledDetected);

        // De-collided 4000-range EventIds
        int[] fourThousandIds = values.Where(static v => v.Value is >= 4000 and < 5000).Select(static v => v.Value).ToArray();
        CollectionAssert.AreEquivalent(ExpectedFourThousandEventIds, fourThousandIds);
    }

    [TestMethod]
    public void DeadLetterRouter_RequiresDialogPoolAndIsNotDisposable()
    {
        Assert.IsFalse(typeof(IDisposable).IsAssignableFrom(typeof(DeadLetterRouter)));

        Assert.ThrowsExactly<ArgumentNullException>(() => new DeadLetterRouter(null!));
    }

    private sealed record TestRequest(string Value);

    private sealed class FakeBrokerTransactionFactory(
        Action onCommit,
        Action<Exception>? onClearPool = null) : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerConnectionSession>(new FakeBrokerConnectionSession(onCommit, onClearPool));

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(onCommit));

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(onCommit));

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class FakeBrokerConnectionSession(
        Action onCommit,
        Action<Exception>? onClearPool) : IBrokerConnectionSession
    {
        public bool IsOpen => true;

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(onCommit));

        public void ClearPoolOnTransientError(Exception exception) => onClearPool?.Invoke(exception);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeBrokerTransactionContext(Action onCommit) : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            onCommit();
            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task SafeRollbackAsync() => Task.CompletedTask;

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeReceiveTransport(
        Func<CancellationToken, IReadOnlyList<ReceivedBrokerMessage>> receive) : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            Task.FromResult(receive(cancellationToken));

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class ImmediateDelayTimeProvider : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new ImmediateTimer(callback, state);

        private sealed class ImmediateTimer : ITimer
        {
            public ImmediateTimer(TimerCallback callback, object? state)
            {
                ThreadPool.QueueUserWorkItem(static s =>
                {
                    (TimerCallback cb, object? st) = ((TimerCallback, object?))s!;
                    cb(st);
                }, (callback, state));
            }

            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
