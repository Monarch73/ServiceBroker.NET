using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Feature #22 Wave 2: <see cref="TSqlInitiatorCleanerWorker"/> drain/rotation handoff
/// and <see cref="DialogPoolManager.RetireTargetServiceAsync"/> T-SQL dialog pool retirement.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
[DoNotParallelize]
public sealed class TSqlInitiatorCleanerWorkerTests
{
    private const string SchemaName = "sb";
    private const string TargetEndpoint = "orders";
    private const string ConnectionString = "Server=localhost;Database=sb_tsql_cleaner_unit;Integrated Security=true;TrustServerCertificate=true;";
    private static readonly DateTimeOffset BaseTime = new(2026, 12, 27, 2, 0, 0, TimeSpan.Zero);

    /// <summary>
    /// Gets or sets the MSTest execution context.
    /// </summary>
    public TestContext TestContext { get; set; } = null!;

    /// <summary>
    /// Verifies <c>EndDialog</c> and <c>Error</c> messages on <c>q_tsql_initiator</c> close conversations
    /// via standard <c>END CONVERSATION</c>, delete matching handles from <see cref="ITSqlDialogPoolStore"/>,
    /// and schedule <c>servicebroker.tsql.dialogs.cleaned</c> post-commit.
    /// </summary>
    [TestMethod]
    public async Task ProcessCleanerBatchAsync_EndDialogAndError_ClosesCleanlyDeletesHandleAndSchedulesMetricPostCommit()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildModel();
        Guid endDialogHandle = Guid.NewGuid();
        Guid errorHandle = Guid.NewGuid();
        byte[] errorXml = Encoding.UTF8.GetBytes(
            "<Error xmlns=\"http://schemas.microsoft.com/SQL/ServiceBroker/Error\"><Code>9617</Code><Description>queue disabled</Description></Error>");

        var store = new FakeTSqlDialogPoolStore();
        var transport = new RecordingTransport();
        var txFactory = new RecordingTransactionFactory();
        var logger = new RecordingLogger<TSqlInitiatorCleanerWorker>();
        using TSqlInitiatorCleanerWorker worker = CreateWorker(model, store, transport, txFactory, logger);

        var batch = new ReceivedBrokerMessage[]
        {
            new(Guid.NewGuid(), endDialogHandle, 1, ServiceBrokerSystemMessageTypes.EndDialog, ReadOnlyMemory<byte>.Empty, model.TSqlInitiatorServiceUri, model.MessagingContractUri, 1),
            new(Guid.NewGuid(), errorHandle, 2, ServiceBrokerSystemMessageTypes.Error, errorXml, model.TSqlInitiatorServiceUri, model.MessagingContractUri, 1),
        };
        var postCommitActions = new List<Action>();
        var tx = new RecordingTransactionContext(1);

        long cleanedBefore = 0;
        long cleanedAfter = 0;
        using var listener = CreateCounterListener("servicebroker.tsql.dialogs.cleaned", count => cleanedAfter += count);

        await worker.ProcessCleanerBatchAsync(SchemaName, tx, batch, postCommitActions, ct);

        // Metrics must NOT fire before commit.
        Assert.AreEqual(cleanedBefore, cleanedAfter);
        Assert.HasCount(2, postCommitActions);

        // Both handles must be deleted inside the batch transaction and ended cleanly.
        CollectionAssert.AreEqual(new[] { endDialogHandle, errorHandle }, store.DeletedHandles.ToArray());
        CollectionAssert.AreEqual(new[] { endDialogHandle, errorHandle }, transport.EndedHandles.Select(static e => e.Handle).ToArray());
        Assert.IsTrue(transport.EndedHandles.All(static e => e.ErrorCode is null && e.ErrorDescription is null));

        foreach (Action action in postCommitActions)
        {
            action();
        }

        Assert.AreEqual(2L, cleanedAfter);
    }

    /// <summary>
    /// Verifies expired <c>[sb].[TSqlDialogPool]</c> rows rotate via a two-transaction handoff:
    /// Tx 1 opens a fresh dialog and swaps the slot; Tx 2 closes the replaced old handle cleanly,
    /// records <c>servicebroker.tsql.dialogs.rotated</c>, and logs <see cref="ServiceBrokerLogEventIds.TSqlDialogPoolRotated"/>.
    /// </summary>
    [TestMethod]
    public async Task RotateExpiredDialogsAsync_ExpiredSlot_PerformsTwoTransactionHandoffAndLogsEvent()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildModel();
        string targetServiceUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, TargetEndpoint);
        Guid oldHandle = Guid.NewGuid();
        Guid newHandle = Guid.NewGuid();

        var store = new FakeTSqlDialogPoolStore();
        store.ExpiredSlots.Add(new TSqlExpiredDialogSlot(targetServiceUri, 3, oldHandle));
        store.ReplaceResultFactory = () => oldHandle;

        var transport = new RecordingTransport();
        transport.NextBeginDialogHandles.Enqueue(newHandle);
        var txFactory = new RecordingTransactionFactory();
        var logger = new RecordingLogger<TSqlInitiatorCleanerWorker>();
        using TSqlInitiatorCleanerWorker worker = CreateWorker(
            model,
            store,
            transport,
            txFactory,
            logger,
            maxDialogAge: TimeSpan.FromMinutes(30));

        long rotatedCount = 0;
        using var listener = CreateCounterListener("servicebroker.tsql.dialogs.rotated", count => rotatedCount += count);

        int rotated = await worker.RotateExpiredDialogsAsync(model, ct);

        Assert.AreEqual(1, rotated);
        Assert.AreEqual(1L, rotatedCount);
        Assert.AreEqual(2, txFactory.AutonomousExecutionCount, "Rotation must execute in two distinct autonomous transactions.");

        // Tx 1: BeginDialog from T-SQL initiator to target on messaging contract + conditional replace.
        Assert.HasCount(1, transport.BegunDialogs);
        Assert.AreEqual(model.TSqlInitiatorServiceUri, transport.BegunDialogs[0].FromService);
        Assert.AreEqual(targetServiceUri, transport.BegunDialogs[0].ToService);
        Assert.AreEqual(model.MessagingContractUri, transport.BegunDialogs[0].ContractUri);
        Assert.IsFalse(transport.BegunDialogs[0].EnableEncryption);
        Assert.AreEqual(1, transport.BegunDialogs[0].TransactionId);

        Assert.HasCount(1, store.ReplaceCalls);
        Assert.AreEqual(1, store.ReplaceCalls[0].TransactionId);
        Assert.AreEqual(oldHandle, store.ReplaceCalls[0].OldHandle);
        Assert.AreEqual(newHandle, store.ReplaceCalls[0].NewHandle);
        Assert.AreEqual(BaseTime.UtcDateTime, store.ReplaceCalls[0].CreatedAtUtc);
        Assert.AreEqual(BaseTime.AddMinutes(30).UtcDateTime, store.ReplaceCalls[0].ExpiresAtUtc);

        // Tx 2: Close replaced old handle strictly post-commit in a separate transaction.
        Assert.HasCount(1, transport.EndedHandles);
        Assert.AreEqual(oldHandle, transport.EndedHandles[0].Handle);
        Assert.AreEqual(2, transport.EndedHandles[0].TransactionId);

        Assert.IsTrue(
            logger.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TSqlDialogPoolRotated),
            "Expected EventId 4015 (TSqlDialogPoolRotated) to be logged.");
    }

    /// <summary>
    /// Verifies that when a concurrent worker already replaced or deleted an expired slot
    /// (<see cref="ITSqlDialogPoolStore.ReplaceExpiredSlotAsync"/> returns <see langword="null"/>),
    /// the unused newly opened dialog is closed cleanly inside Tx 1 and the expected old handle is never touched.
    /// </summary>
    [TestMethod]
    public async Task RotateExpiredDialogsAsync_ConcurrentReplacementRace_ClosesUnusedNewHandleInTx1WithoutTouchingOldHandle()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildModel();
        string targetServiceUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, TargetEndpoint);
        Guid oldHandle = Guid.NewGuid();
        Guid unusedNewHandle = Guid.NewGuid();

        var store = new FakeTSqlDialogPoolStore();
        store.ExpiredSlots.Add(new TSqlExpiredDialogSlot(targetServiceUri, 7, oldHandle));
        store.ReplaceResultFactory = () => null;

        var transport = new RecordingTransport();
        transport.NextBeginDialogHandles.Enqueue(unusedNewHandle);
        var txFactory = new RecordingTransactionFactory();
        var logger = new RecordingLogger<TSqlInitiatorCleanerWorker>();
        using TSqlInitiatorCleanerWorker worker = CreateWorker(model, store, transport, txFactory, logger);

        long rotatedCount = 0;
        using var listener = CreateCounterListener("servicebroker.tsql.dialogs.rotated", count => rotatedCount += count);

        int rotated = await worker.RotateExpiredDialogsAsync(model, ct);

        Assert.AreEqual(0, rotated);
        Assert.AreEqual(0L, rotatedCount);
        Assert.AreEqual(1, txFactory.AutonomousExecutionCount, "Concurrent replacement race must not execute Tx 2.");

        Assert.HasCount(1, transport.EndedHandles);
        Assert.AreEqual(unusedNewHandle, transport.EndedHandles[0].Handle);
        Assert.AreEqual(1, transport.EndedHandles[0].TransactionId, "Unused new handle must be closed inside Tx 1.");
        Assert.IsFalse(
            transport.EndedHandles.Any(e => e.Handle == oldHandle),
            "Must never close expectedOldHandle when ReplaceExpiredSlotAsync returns null.");
        Assert.IsFalse(
            logger.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TSqlDialogPoolRotated));
    }

    /// <summary>
    /// Verifies that when closing the superseded old handle fails post-swap (Tx 2),
    /// <see cref="ServiceBrokerLogEventIds.TSqlDialogOldHandleCloseFailed"/> is logged instead of the
    /// transient outage retry event, and the already-swapped rotation still completes cleanly.
    /// </summary>
    [TestMethod]
    public async Task RotateExpiredDialogsAsync_OldHandleCloseFailsPostSwap_LogsEvent4016AndCompletes()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildModel();
        string targetServiceUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, TargetEndpoint);
        Guid oldHandle = Guid.NewGuid();
        Guid newHandle = Guid.NewGuid();

        var store = new FakeTSqlDialogPoolStore();
        store.ExpiredSlots.Add(new TSqlExpiredDialogSlot(targetServiceUri, 1, oldHandle));
        store.ReplaceResultFactory = () => oldHandle;

        var transport = new RecordingTransport
        {
            EndConversationException = new InvalidOperationException("Simulated post-swap close failure"),
        };
        transport.NextBeginDialogHandles.Enqueue(newHandle);
        var txFactory = new RecordingTransactionFactory();
        var logger = new RecordingLogger<TSqlInitiatorCleanerWorker>();
        using TSqlInitiatorCleanerWorker worker = CreateWorker(model, store, transport, txFactory, logger);

        int rotated = await worker.RotateExpiredDialogsAsync(model, ct);

        Assert.AreEqual(1, rotated);
        Assert.IsTrue(
            logger.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TSqlDialogOldHandleCloseFailed),
            "Expected EventId 4016 (TSqlDialogOldHandleCloseFailed) to be logged.");
        Assert.IsFalse(
            logger.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TSqlInitiatorCleanerTransientOutage),
            "Must not log transient outage retry event (4013) on post-swap old-handle close failure.");
        Assert.IsTrue(
            logger.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.TSqlDialogPoolRotated),
            "Expected EventId 4015 (TSqlDialogPoolRotated) to still be logged after swap.");
    }

    /// <summary>
    /// Verifies <see cref="TSqlInitiatorCleanerWorker.ComputeRotationInterval"/> bounds the interval to
    /// <c>min(60s, MaxDialogAge / 2)</c>.
    /// </summary>
    [TestMethod]
    public void ComputeRotationInterval_ClampsToSixtySecondsOrHalfMaxDialogAge()
    {
        Assert.AreEqual(TimeSpan.FromSeconds(60), TSqlInitiatorCleanerWorker.ComputeRotationInterval(TimeSpan.FromHours(1)));
        Assert.AreEqual(TimeSpan.FromSeconds(60), TSqlInitiatorCleanerWorker.ComputeRotationInterval(TimeSpan.FromSeconds(120)));
        Assert.AreEqual(TimeSpan.FromSeconds(30), TSqlInitiatorCleanerWorker.ComputeRotationInterval(TimeSpan.FromSeconds(60)));
        Assert.AreEqual(TimeSpan.FromSeconds(2), TSqlInitiatorCleanerWorker.ComputeRotationInterval(TimeSpan.FromSeconds(4)));
        Assert.AreEqual(TimeSpan.FromSeconds(60), TSqlInitiatorCleanerWorker.ComputeRotationInterval(TimeSpan.Zero));
    }

    /// <summary>
    /// Verifies <see cref="DialogPoolManager.RetireTargetServiceAsync"/> deletes and closes matching handles
    /// from both <c>[sb].[DialogPool]</c> and <c>[sb].[TSqlDialogPool]</c> inside the same autonomous batch.
    /// </summary>
    [TestMethod]
    public async Task DialogPoolManager_RetireTargetServiceAsync_AlsoRetiresAndDeduplicatesTSqlDialogPoolHandles()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildModel();
        string targetServiceUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, TargetEndpoint);

        Guid brokerOnlyHandle = Guid.NewGuid();
        Guid sharedHandle = Guid.NewGuid();
        Guid tsqlOnlyHandle = Guid.NewGuid();

        var brokerStore = new FakeDialogPoolStore([brokerOnlyHandle, sharedHandle]);
        var tsqlStore = new FakeTSqlDialogPoolStore();
        tsqlStore.TargetHandlesToReturn.AddRange([sharedHandle, tsqlOnlyHandle]);

        var transport = new RecordingTransport();
        var txFactory = new RecordingTransactionFactory();
        var options = Options.Create(new SqlServerTransportOptions { ConnectionString = ConnectionString });

        using var manager = new DialogPoolManager(
            brokerStore,
            txFactory,
            transport,
            options,
            timeProvider: new FixedTimeProvider(BaseTime),
            tsqlDialogPoolStore: tsqlStore);

        int retiredCount = await manager.RetireTargetServiceAsync(SchemaName, targetServiceUri, ct);

        Assert.AreEqual(3, retiredCount);
        CollectionAssert.AreEquivalent(
            new[] { brokerOnlyHandle, sharedHandle, tsqlOnlyHandle },
            transport.EndedHandles.Select(static e => e.Handle).ToArray());
        Assert.AreEqual(1, txFactory.AutonomousExecutionCount, "Broker and T-SQL handles must close in the same autonomous batch.");
        CollectionAssert.AreEqual(new[] { targetServiceUri }, tsqlStore.RetiredTargets.ToArray());
    }

    /// <summary>
    /// Verifies <see cref="DialogPoolManager.RecoverBrokenSlotAsync"/> purges <c>[sb].[TSqlDialogPool]</c>
    /// alongside <c>[sb].[DialogPool]</c> when <c>service_broker_guid</c> changes (<c>NEW_BROKER</c>).
    /// </summary>
    [TestMethod]
    public async Task DialogPoolManager_RecoverBrokenSlotAsync_NewBrokerDetected_PurgesTSqlDialogPool()
    {
        CancellationToken ct = TestContext.CancellationToken;
        TopologyModel model = BuildModel();
        string targetServiceUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, TargetEndpoint);

        Guid initialBrokerGuid = Guid.NewGuid();
        Guid newBrokerGuid = Guid.NewGuid();
        var brokerStore = new FakeDialogPoolStore([]) { CurrentServiceBrokerGuid = initialBrokerGuid };
        var tsqlStore = new FakeTSqlDialogPoolStore();
        var transport = new RecordingTransport();
        var txFactory = new RecordingTransactionFactory();
        var options = Options.Create(new SqlServerTransportOptions { ConnectionString = ConnectionString });

        using var manager = new DialogPoolManager(
            brokerStore,
            txFactory,
            transport,
            options,
            timeProvider: new FixedTimeProvider(BaseTime),
            tsqlDialogPoolStore: tsqlStore);

        await manager.CaptureServiceBrokerGuidAsync(ct);

        brokerStore.CurrentServiceBrokerGuid = newBrokerGuid;
        await manager.RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex: 0, failedHandle: Guid.NewGuid(), cancellationToken: ct);

        Assert.AreEqual(1L, manager.NewBrokerRecoveryCount);
        CollectionAssert.AreEqual(new[] { SchemaName }, brokerStore.DeletedByInitiatorSchemas.ToArray());
        CollectionAssert.AreEqual(new[] { SchemaName }, tsqlStore.DeletedAllSchemas.ToArray());
    }

    private static TopologyModel BuildModel() =>
        TopologyModel.Build(new TopologyOptions
        {
            SchemaName = SchemaName,
            Endpoints = { new EndpointTopologyDefinition(TargetEndpoint) },
        });

    private static TSqlInitiatorCleanerWorker CreateWorker(
        TopologyModel model,
        ITSqlDialogPoolStore store,
        IServiceBrokerTransport transport,
        IBrokerTransactionFactory txFactory,
        ILogger<TSqlInitiatorCleanerWorker> logger,
        TimeSpan? maxDialogAge = null)
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = ConnectionString,
            MaxDialogAge = maxDialogAge ?? TimeSpan.FromHours(1),
        });
        return new TSqlInitiatorCleanerWorker(
            new FakeTopologyStateProvider(model),
            store,
            txFactory,
            transport,
            options,
            new ServiceBrokerSystemMessageHandler(transport),
            logger,
            new FixedTimeProvider(BaseTime));
    }

    private static MeterListener CreateCounterListener(string instrumentName, Action<long> onMeasurement)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (string.Equals(instrument.Meter.Name, ServiceBrokerMetrics.MeterName, StringComparison.Ordinal)
                    && string.Equals(instrument.Name, instrumentName, StringComparison.Ordinal))
                {
                    meterListener.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, measurement, _, _) => onMeasurement(measurement));
        listener.Start();
        return listener;
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed record BegunDialogCall(int TransactionId, string FromService, string ToService, string ContractUri, bool EnableEncryption, Guid Handle);

    private sealed record EndedHandleCall(int TransactionId, Guid Handle, int? ErrorCode, string? ErrorDescription);

    private sealed record ReplaceSlotCall(int TransactionId, string TargetService, int SlotIndex, Guid OldHandle, Guid NewHandle, DateTime CreatedAtUtc, DateTime ExpiresAtUtc);

    private sealed record RecordedLogEntry(LogLevel Level, EventId EventId, string Message);

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<RecordedLogEntry> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue(new RecordedLogEntry(logLevel, eventId, formatter(state, exception)));
    }

    private sealed class FakeTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "svc-tsql-cleaner-test";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName)
        {
            endpointName = null;
            return false;
        }
    }

    private sealed class RecordingTransactionContext(int id) : IBrokerTransactionContext
    {
        public int Id { get; } = id;
        public bool Committed { get; private set; }
        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            Committed = true;
            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingTransactionFactory : IBrokerTransactionFactory
    {
        private int _nextId;

        public int AutonomousExecutionCount { get; private set; }

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new RecordingTransactionContext(Interlocked.Increment(ref _nextId)));

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new RecordingTransactionContext(Interlocked.Increment(ref _nextId)));

        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            AutonomousExecutionCount++;
            await using var tx = new RecordingTransactionContext(Interlocked.Increment(ref _nextId));
            await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            AutonomousExecutionCount++;
            await using var tx = new RecordingTransactionContext(Interlocked.Increment(ref _nextId));
            TResult result = await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return result;
        }
    }

    private sealed class RecordingTransport : IServiceBrokerTransport
    {
        public Queue<Guid> NextBeginDialogHandles { get; } = new();
        public List<BegunDialogCall> BegunDialogs { get; } = [];
        public List<EndedHandleCall> EndedHandles { get; } = [];
        public Exception? EndConversationException { get; set; }

        public Task<Guid> BeginDialogAsync(
            IBrokerTransactionContext transaction,
            string fromServiceUri,
            string toServiceUri,
            string contractUri,
            bool enableEncryption = false,
            int? lifetimeSeconds = null,
            string? brokerInstanceSpecifier = null,
            Guid? relatedConversationGroupId = null,
            CancellationToken cancellationToken = default)
        {
            Guid handle = NextBeginDialogHandles.Count > 0 ? NextBeginDialogHandles.Dequeue() : Guid.NewGuid();
            int txId = ((RecordingTransactionContext)transaction).Id;
            BegunDialogs.Add(new BegunDialogCall(txId, fromServiceUri, toServiceUri, contractUri, enableEncryption, handle));
            return Task.FromResult(handle);
        }

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default)
        {
            if (EndConversationException is not null)
            {
                return Task.FromException(EndConversationException);
            }

            int txId = ((RecordingTransactionContext)transaction).Id;
            EndedHandles.Add(new EndedHandleCall(txId, conversationHandle, errorCode, errorDescription));
            return Task.CompletedTask;
        }

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class FakeTSqlDialogPoolStore : ITSqlDialogPoolStore
    {
        public List<Guid> DeletedHandles { get; } = [];
        public List<TSqlExpiredDialogSlot> ExpiredSlots { get; } = [];
        public List<ReplaceSlotCall> ReplaceCalls { get; } = [];
        public List<Guid> TargetHandlesToReturn { get; } = [];
        public List<string> RetiredTargets { get; } = [];
        public List<string> DeletedAllSchemas { get; } = [];
        public Func<Guid?>? ReplaceResultFactory { get; set; }

        public Task DeleteByConversationHandleAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            CancellationToken cancellationToken = default)
        {
            DeletedHandles.Add(conversationHandle);
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<TSqlExpiredDialogSlot>> ListExpiredSlotsAsync(
            string schemaName,
            DateTime utcNow,
            int maxBatchSize,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TSqlExpiredDialogSlot>>(ExpiredSlots.Take(maxBatchSize).ToList());

        public Task<Guid?> ReplaceExpiredSlotAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string targetService,
            int slotIndex,
            Guid expectedOldHandle,
            Guid newHandle,
            DateTime createdAtUtc,
            DateTime expiresAtUtc,
            CancellationToken cancellationToken = default)
        {
            int txId = ((RecordingTransactionContext)transaction).Id;
            ReplaceCalls.Add(new ReplaceSlotCall(txId, targetService, slotIndex, expectedOldHandle, newHandle, createdAtUtc, expiresAtUtc));
            Guid? result = ReplaceResultFactory is not null ? ReplaceResultFactory() : expectedOldHandle;
            return Task.FromResult(result);
        }

        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(
            string schemaName,
            string targetService,
            CancellationToken cancellationToken = default)
        {
            RetiredTargets.Add(targetService);
            return Task.FromResult<IReadOnlyList<Guid>>([.. TargetHandlesToReturn]);
        }

        public Task DeleteAllAsync(
            string schemaName,
            CancellationToken cancellationToken = default)
        {
            DeletedAllSchemas.Add(schemaName);
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            IReadOnlySet<string> excludedRemoteTargetServices,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<Guid>>([]);
    }

    private sealed class FakeDialogPoolStore(IReadOnlyList<Guid> targetHandles) : IDialogPoolStore
    {
        public Guid CurrentServiceBrokerGuid { get; set; }
        public List<string> DeletedByInitiatorSchemas { get; } = [];

        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) =>
            Task.FromResult<PersistedDialogSlot?>(null);

        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default)
        {
            DeletedByInitiatorSchemas.Add(schemaName);
            return Task.CompletedTask;
        }

        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) =>
            Task.FromResult(targetHandles);

        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(CurrentServiceBrokerGuid);

        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlySet<Guid>>(new HashSet<Guid>());
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlySet<string>>(new HashSet<string>(StringComparer.OrdinalIgnoreCase));
    }
}
