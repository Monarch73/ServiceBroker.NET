using System.Text;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies canonical dialog-slot ordering, single-slot unordered batch affinity, and bounded SQL Error 1205
/// deadlock retry behavior in <see cref="BrokerEngine"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BrokerEngineBatchDeadlockPreventionTests
{
    private static readonly string[] ExpectedOriginalOrder = ["z-5-a", "a-5-a", "a-1-a", "z-1-a", "a-1-b", "z-5-b"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task SendBatchAsync_UnorderedMessagesToSingleEndpoint_SelectsOneSlotAndReusesIt()
    {
        var dialogPool = new RecordingDialogPool();
        var txFactory = new FakeTransactionFactory();
        using BrokerEngine engine = CreateEngine(dialogPool, txFactory);

        var batch = Enumerable.Range(0, 10)
            .Select(static i => ("orders", (ReadOnlyMemory<byte>)Encoding.UTF8.GetBytes($"msg-{i}"), (string?)null))
            .ToArray();

        await engine.SendBatchAsync(batch, TestContext.CancellationToken);

        Assert.AreEqual(1, dialogPool.SelectSlotCalls.Count);
        Assert.IsNull(dialogPool.SelectSlotCalls[0].PartitionKey);
        Assert.AreEqual(10, dialogPool.SentItems.Count);
        Assert.IsTrue(dialogPool.SentItems.All(item => item.SlotIndex == dialogPool.SentItems[0].SlotIndex));
        CollectionAssert.AreEqual(
            Enumerable.Range(0, 10).Select(static i => $"msg-{i}").ToArray(),
            dialogPool.SentItems.Select(static item => Encoding.UTF8.GetString(item.Body.Span)).ToArray());
        Assert.AreEqual(1, txFactory.CommitCount);
        Assert.AreEqual(0, txFactory.RollbackCount);
    }

    [TestMethod]
    public async Task SendBatchAsync_MultiEndpointAndMultiPartition_PreLocksAllDialogsAndSendsInOriginalOrder()
    {
        var trace = new List<string>();
        var dialogPool = new RecordingDialogPool
        {
            SlotResolver = static (partitionKey, _) => partitionKey switch
            {
                "p-high" => 5,
                "p-low" => 1,
                _ => 0,
            },
            Trace = trace,
        };
        var transport = new UnusedServiceBrokerTransport { Trace = trace };
        var txFactory = new FakeTransactionFactory();
        using BrokerEngine engine = CreateEngine(dialogPool, txFactory, transport: transport);

        (string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)[] batch =
        [
            ("zeta", Encoding.UTF8.GetBytes("z-5-a"), "p-high"),
            ("alpha", Encoding.UTF8.GetBytes("a-5-a"), "p-high"),
            ("alpha", Encoding.UTF8.GetBytes("a-1-a"), "p-low"),
            ("zeta", Encoding.UTF8.GetBytes("z-1-a"), "p-low"),
            ("alpha", Encoding.UTF8.GetBytes("a-1-b"), "p-low"),
            ("zeta", Encoding.UTF8.GetBytes("z-5-b"), "p-high"),
        ];

        await engine.SendBatchAsync(batch, TestContext.CancellationToken);

        Assert.AreEqual(1, transport.LockCallCount, "Multi-dialog batch must pre-lock all distinct dialogs once before the first send.");
        Assert.AreEqual(4, transport.LastLockedHandles.Count, "Expected exactly 4 distinct dialog handles locked.");
        Assert.IsTrue(trace[0].StartsWith("lock:", StringComparison.Ordinal), "LockConversationsAsync must execute before the first SEND.");
        CollectionAssert.AreEqual(
            ExpectedOriginalOrder,
            dialogPool.SentItems.Select(static item => Encoding.UTF8.GetString(item.Body.Span)).ToArray());
        Assert.AreEqual(1, txFactory.CommitCount);
        Assert.AreEqual(0, txFactory.RollbackCount);
    }

    [TestMethod]
    public async Task SendBatchAsync_DeadlockOnFirstTwoAttempts_RollsBackAndCommitsOnThirdAttempt()
    {
        var dialogPool = new RecordingDialogPool { FailWithDeadlockAttempts = 2 };
        var txFactory = new FakeTransactionFactory();
        using BrokerEngine engine = CreateEngine(dialogPool, txFactory, new InstantDelayTimeProvider());

        (string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)[] batch =
        [
            ("orders", Encoding.UTF8.GetBytes("m1"), null),
            ("orders", Encoding.UTF8.GetBytes("m2"), null),
        ];

        await engine.SendBatchAsync(batch, TestContext.CancellationToken);

        Assert.AreEqual(3, txFactory.BeginCount);
        Assert.AreEqual(2, txFactory.RollbackCount);
        Assert.AreEqual(1, txFactory.CommitCount);
    }

    [TestMethod]
    public async Task SendBatchAsync_PersistentDeadlockBeyondMaxRetries_PropagatesDeadlockException()
    {
        var dialogPool = new RecordingDialogPool { FailWithDeadlockAttempts = 10 };
        var txFactory = new FakeTransactionFactory();
        using BrokerEngine engine = CreateEngine(dialogPool, txFactory, new InstantDelayTimeProvider());

        (string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)[] batch =
        [
            ("orders", Encoding.UTF8.GetBytes("m1"), null),
        ];

        var ex = await Assert.ThrowsExactlyAsync<FakeDeadlockException>(
            () => engine.SendBatchAsync(batch, TestContext.CancellationToken));

        Assert.AreEqual(SqlErrorNumbers.DeadlockVictim, ex.SqlErrorNumber);
        Assert.AreEqual(4, txFactory.BeginCount);
        Assert.AreEqual(4, txFactory.RollbackCount);
        Assert.AreEqual(0, txFactory.CommitCount);
    }

    private static BrokerEngine CreateEngine(
        RecordingDialogPool dialogPool,
        FakeTransactionFactory txFactory,
        TimeProvider? timeProvider = null,
        UnusedServiceBrokerTransport? transport = null)
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.None,
            SkipBrokerReadinessCheck = true,
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(1),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(5),
        });
        var sqlFactory = new UnusedSqlConnectionFactory();
        var provisioner = new TopologyProvisioner(sqlFactory);
        var multicast = new MulticastPublishEndpoint(
            new UnusedDialogPoolStore(),
            transport ?? new UnusedServiceBrokerTransport(),
            new UnusedSubscriptionRegistry(),
            dialogPool,
            options,
            new SystemTextJsonMessageSerializer());

        return new BrokerEngine(
            sqlFactory,
            txFactory,
            provisioner,
            dialogPool,
            multicast,
            options,
            timeProvider: timeProvider);
    }

    private sealed class FakeDeadlockException()
        : Exception("Transaction was deadlocked on lock resources (1205)."), ISqlErrorCodeProvider
    {
        public int SqlErrorNumber => SqlErrorNumbers.DeadlockVictim;
    }

    private sealed class InstantDelayTimeProvider : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            ArgumentNullException.ThrowIfNull(callback);
            return new Timer(_ => callback(state), null, TimeSpan.Zero, Timeout.InfiniteTimeSpan);
        }
    }

    private sealed class RecordingDialogPool : IDialogPool
    {
        private int _nextSlot;
        private int _sendAttempts;
        private readonly Dictionary<(string Target, int Slot), Guid> _handleMap = [];

        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public int FailWithDeadlockAttempts { get; set; }
        public Func<string?, string?, int>? SlotResolver { get; set; }
        public List<string>? Trace { get; set; }
        public List<(string? PartitionKey, string? Target)> SelectSlotCalls { get; } = [];
        public List<(string TargetServiceUri, int SlotIndex, ReadOnlyMemory<byte> Body)> SentItems { get; } = [];

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null)
        {
            SelectSlotCalls.Add((partitionKey, targetServiceOrEndpoint));
            return SlotResolver is not null
                ? SlotResolver(partitionKey, targetServiceOrEndpoint)
                : _nextSlot++;
        }

        public Task<CachedDialogSlot> AcquireSlotAsync(
            ITopologyModel model,
            string targetServiceUri,
            int slotIndex,
            string? contractUri = null,
            CancellationToken cancellationToken = default)
        {
            if (!_handleMap.TryGetValue((targetServiceUri, slotIndex), out Guid handle))
            {
                handle = Guid.NewGuid();
                _handleMap[(targetServiceUri, slotIndex)] = handle;
            }

            return Task.FromResult(new CachedDialogSlot(handle, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddHours(1), 0));
        }

        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(
            ITopologyModel model,
            string targetServiceUri,
            int slotIndex,
            Guid failedHandle,
            string? contractUri = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendWithRecoveryAsync(
            ITopologyModel model,
            IBrokerTransactionContext transaction,
            string targetServiceUri,
            int slotIndex,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            string? contractUri = null,
            CancellationToken cancellationToken = default)
        {
            int attempt = ++_sendAttempts;
            if (attempt <= FailWithDeadlockAttempts)
            {
                throw new FakeDeadlockException();
            }

            SentItems.Add((targetServiceUri, slotIndex, messageBody));
            Trace?.Add($"send:{targetServiceUri}:{slotIndex}");
            return Task.CompletedTask;
        }

        public Task InvalidateHandleAsync(
            string schemaName,
            Guid conversationHandle,
            IBrokerTransactionContext? transaction = null,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<int> RetireTargetServiceAsync(
            string schemaName,
            string targetServiceUri,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class FakeTransactionFactory : IBrokerTransactionFactory
    {
        public int BeginCount { get; private set; }
        public int CommitCount { get; private set; }
        public int RollbackCount { get; private set; }

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(
            bool ensureXactAbortOff = false,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default)
        {
            BeginCount++;
            return ValueTask.FromResult<IBrokerTransactionContext>(new FakeTransactionContext(this));
        }

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task ExecuteAutonomousAsync(
            Func<IBrokerTransactionContext, CancellationToken, Task> action,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<TResult> ExecuteAutonomousAsync<TResult>(
            Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        private sealed class FakeTransactionContext(FakeTransactionFactory owner) : IBrokerTransactionContext
        {
            public Task CommitAsync(CancellationToken cancellationToken = default)
            {
                owner.CommitCount++;
                return Task.CompletedTask;
            }

            public Task RollbackAsync(CancellationToken cancellationToken = default)
            {
                owner.RollbackCount++;
                return Task.CompletedTask;
            }

            public Task SafeRollbackAsync()
            {
                owner.RollbackCount++;
                return Task.CompletedTask;
            }

            public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class UnusedSqlConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public string DescribeTarget() => "fake/unused";
    }

    private sealed class UnusedDialogPoolStore : IDialogPoolStore
    {
        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    private sealed class UnusedServiceBrokerTransport : IServiceBrokerTransport
    {
        public int LockCallCount { get; private set; }
        public IReadOnlyList<Guid> LastLockedHandles { get; private set; } = [];
        public List<string>? Trace { get; set; }

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default)
        {
            LockCallCount++;
            LastLockedHandles = [.. conversationHandles];
            Trace?.Add($"lock:{conversationHandles.Count}");
            return Task.CompletedTask;
        }
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    private sealed class UnusedSubscriptionRegistry : ISubscriptionRegistry
    {
        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings) => throw new NotSupportedException();
        public Task UpsertSubscriptionBindingsAsync(string schemaName, string subscriberServiceUri, string endpointName, IReadOnlyList<SubscriptionBinding> bindings, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, Func<MessageRoutingContext> getRoutingContext, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public void InvalidateCache() => throw new NotSupportedException();
        public Task<IReadOnlyList<ServiceBroker.Net.Management.SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }
}
