using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Tests.Fixtures;
using ServiceBroker.Net.Tests.Unit;
using ServiceBroker.Net.Tests.Unit.Outbox;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server integration tests for <c>ServiceBroker.Net.EntityFrameworkCore</c> verifying
/// <c>UPDLOCK, READPAST, ROWLOCK</c> multi-replica claiming, crash recovery, concurrent inbox race safety,
/// atomic consumer rollback, and <c>SqlServerRetryingExecutionStrategy</c> compatibility.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class SqlServerOutboxInboxIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task MultiReplica_UpdlockReadpastRowlock_Delivers220RowsExactlyOnce()
    {
        const int totalRows = 220;
        const int replicaCount = 4;

        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 9, 1, 10, 0, 0, TimeSpan.Zero));
        var deliveredIds = new ConcurrentBag<Guid>();
        var dispatcher = new RecordingRawTransportDispatcher
        {
            OnPublishBatchAsync = (batch, _) =>
            {
                foreach (PreparedOutgoingEnvelope envelope in batch)
                {
                    deliveredIds.Add(envelope.MessageId);
                }

                return Task.CompletedTask;
            },
        };

        await using ServiceProvider seedProvider = BuildSqlServerProvider(
            testDb.ConnectionString,
            time,
            dispatcher,
            enableRetryOnFailure: false,
            queryMessageLimit: 25);
        await EnsureCreatedAsync(seedProvider, TestContext.CancellationToken);

        var expectedIds = new HashSet<Guid>();
        await using (AsyncServiceScope seedScope = seedProvider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            DateTime now = time.GetUtcNow().UtcDateTime;
            for (int i = 0; i < totalRows; i++)
            {
                Guid id = Guid.CreateVersion7();
                expectedIds.Add(id);
                db.Set<OutboxMessage>().Add(CreatePendingMessage(id, now));
            }

            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        ServiceProvider[] replicaProviders = new ServiceProvider[replicaCount];
        try
        {
            for (int i = 0; i < replicaCount; i++)
            {
                replicaProviders[i] = BuildSqlServerProvider(
                    testDb.ConnectionString,
                    time,
                    dispatcher,
                    enableRetryOnFailure: false,
                    queryMessageLimit: 15);
            }

            Task<int>[] workers = replicaProviders
                .Select(provider => Task.Run(async () =>
                {
                    var service = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
                    int replicaDelivered = 0;
                    while (true)
                    {
                        int count = await service.DeliverNextBatchAsync(TestContext.CancellationToken);
                        if (count == 0)
                        {
                            break;
                        }

                        replicaDelivered += count;
                    }

                    return replicaDelivered;
                }, TestContext.CancellationToken))
                .ToArray();

            int[] counts = await Task.WhenAll(workers);
            Assert.AreEqual(totalRows, counts.Sum());
        }
        finally
        {
            foreach (ServiceProvider replica in replicaProviders)
            {
                if (replica is not null)
                {
                    await replica.DisposeAsync();
                }
            }
        }

        Guid[] allDelivered = [.. deliveredIds];
        Assert.HasCount(totalRows, allDelivered);
        Assert.HasCount(totalRows, allDelivered.Distinct().ToArray());
        Assert.IsTrue(expectedIds.SetEquals(allDelivered));
    }

    [TestMethod]
    public async Task CrashRecovery_ExpiredLease_ReclaimedAndDeliveredOnceByPeerWorker()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 9, 2, 10, 0, 0, TimeSpan.Zero));
        var deliveredIds = new ConcurrentQueue<Guid>();
        var dispatcher = new RecordingRawTransportDispatcher
        {
            OnPublishBatchAsync = (batch, _) =>
            {
                foreach (PreparedOutgoingEnvelope envelope in batch)
                {
                    deliveredIds.Enqueue(envelope.MessageId);
                }

                return Task.CompletedTask;
            },
        };

        await using ServiceProvider workerAProvider = BuildSqlServerProvider(
            testDb.ConnectionString,
            time,
            dispatcher,
            enableRetryOnFailure: false,
            queryMessageLimit: 10);
        await using ServiceProvider workerBProvider = BuildSqlServerProvider(
            testDb.ConnectionString,
            time,
            dispatcher,
            enableRetryOnFailure: false,
            queryMessageLimit: 10);

        await EnsureCreatedAsync(workerAProvider, TestContext.CancellationToken);

        Guid messageId = Guid.CreateVersion7();
        await using (AsyncServiceScope seedScope = workerAProvider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            db.Set<OutboxMessage>().Add(CreatePendingMessage(messageId, time.GetUtcNow().UtcDateTime));
            await db.SaveChangesAsync(TestContext.CancellationToken);

            // Worker A claims the row and simulates crashing before MarkDeliveredAsync.
            var store = seedScope.ServiceProvider.GetRequiredService<IOutboxStore>();
            IReadOnlyList<OutboxMessageRecord> claimed = await store.ClaimBatchAsync(
                Guid.CreateVersion7(),
                limit: 10,
                time.GetUtcNow(),
                TimeSpan.FromSeconds(30),
                TestContext.CancellationToken);
            Assert.HasCount(1, claimed);
        }

        var workerB = workerBProvider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();

        time.Advance(TimeSpan.FromSeconds(25));
        Assert.AreEqual(0, await workerB.DeliverNextBatchAsync(TestContext.CancellationToken));

        time.Advance(TimeSpan.FromSeconds(6));
        Assert.AreEqual(1, await workerB.DeliverNextBatchAsync(TestContext.CancellationToken));

        Guid[] delivered = [.. deliveredIds];
        Assert.HasCount(1, delivered);
        Assert.AreEqual(messageId, delivered[0]);
    }

    [TestMethod]
    public async Task ConcurrentRedeliveryRace_UniqueConstraintOnInboxStates_ExecutesExactlyOnceWithoutFaulting()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 9, 3, 10, 0, 0, TimeSpan.Zero));
        var dispatcher = new RecordingRawTransportDispatcher();
        var raceInterceptor = new InboxRaceCoordinatorInterceptor();
        var conflictObserver = new SaveChangesConflictObserver();

        await using ServiceProvider provider = BuildSqlServerProvider(
            testDb.ConnectionString,
            time,
            dispatcher,
            enableRetryOnFailure: false,
            queryMessageLimit: 10,
            interceptors: [raceInterceptor, conflictObserver]);
        await EnsureCreatedAsync(provider, TestContext.CancellationToken);

        Guid messageId = Guid.CreateVersion7();
        int executionCount = 0;
        var winnerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseWinner = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        raceInterceptor.Arm(winnerEntered.Task);

        async Task RunDeliveryAttemptAsync()
        {
            await using AsyncServiceScope scope = provider.CreateAsyncScope();
            var filter = scope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var context = new StubConsumeContext(messageId, "sql-race-ep");

            await filter.InvokeAsync(context, async (_, ct) =>
            {
                Interlocked.Increment(ref executionCount);
                winnerEntered.TrySetResult();
                await releaseWinner.Task.WaitAsync(ct);
                db.Orders.Add(new TestOrderEntity { OrderNumber = "RACE-ONCE" });
            }, TestContext.CancellationToken);
        }

        Task first = Task.Run(RunDeliveryAttemptAsync, TestContext.CancellationToken);
        Task second = Task.Run(RunDeliveryAttemptAsync, TestContext.CancellationToken);

        // Wait until the winner holds the uncommitted unique-index X-lock in SQL Server.
        await winnerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);

        // Wait until the second session is actually blocked on SQL Server's lock wait before releasing the winner.
        bool blockedObserved = await WaitForBlockedSessionAsync(
            testDb.ConnectionString,
            TimeSpan.FromSeconds(10),
            TestContext.CancellationToken);
        Assert.IsTrue(blockedObserved, "Expected racing session to block on SQL Server lock before releasing winner.");

        releaseWinner.TrySetResult();

        await Task.WhenAll(first, second);

        Assert.IsTrue(
            conflictObserver.SawUniqueConstraintConflict || raceInterceptor.SawUniqueConstraintConflict,
            "Expected SQL Server error 2601/2627 conflict path to execute.");
        Assert.AreEqual(1, Volatile.Read(ref executionCount));

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Orders.CountAsync(TestContext.CancellationToken));
        InboxState state = await verifyDb.Set<InboxState>().SingleAsync(TestContext.CancellationToken);
        Assert.IsNotNull(state.ProcessedAtUtc);
    }

    [TestMethod]
    public async Task AtomicConsumerRollback_AfterMidHandlerSaveChanges_RollsBackAllThreeAndRetryCommits()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 9, 4, 10, 0, 0, TimeSpan.Zero));
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildSqlServerProvider(
            testDb.ConnectionString,
            time,
            dispatcher,
            enableRetryOnFailure: false,
            queryMessageLimit: 10);
        await EnsureCreatedAsync(provider, TestContext.CancellationToken);

        Guid messageId = Guid.CreateVersion7();

        // Attempt 1: domain insert + SaveChangesAsync + outbox emit + throw.
        await using (AsyncServiceScope failScope = provider.CreateAsyncScope())
        {
            var filter = failScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var db = failScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var outgoingScope = failScope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            var context = new StubConsumeContext(messageId, "rollback-ep");

            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await filter.InvokeAsync(context, async (_, ct) =>
                {
                    db.Orders.Add(new TestOrderEntity { OrderNumber = "ROLLBACK-ME" });
                    await db.SaveChangesAsync(ct);
                    await outgoingScope.CurrentSink!.CaptureAsync(CreatePreparedEnvelope(), ct);
                    throw new InvalidOperationException("consumer crashed after SaveChangesAsync");
                }, TestContext.CancellationToken));
        }

        await using (AsyncServiceScope verifyRollbackScope = provider.CreateAsyncScope())
        {
            var db = verifyRollbackScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(0, await db.Orders.CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(0, await db.Set<InboxState>().CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
        }

        // Attempt 2: retry commits domain entity + InboxState + OutboxMessage atomically.
        await using (AsyncServiceScope retryScope = provider.CreateAsyncScope())
        {
            var filter = retryScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var db = retryScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var outgoingScope = retryScope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            var context = new StubConsumeContext(messageId, "rollback-ep");

            await filter.InvokeAsync(context, async (_, ct) =>
            {
                db.Orders.Add(new TestOrderEntity { OrderNumber = "COMMIT-ON-RETRY" });
                await db.SaveChangesAsync(ct);
                await outgoingScope.CurrentSink!.CaptureAsync(CreatePreparedEnvelope(), ct);
            }, TestContext.CancellationToken);
        }

        await using AsyncServiceScope verifyCommitScope = provider.CreateAsyncScope();
        var verifyDb = verifyCommitScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Orders.CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, await verifyDb.Set<InboxState>().CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, await verifyDb.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task SqlServerRetryingExecutionStrategy_EndToEndAcrossInboxDeliveryAndCleanup()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        var startUtc = new DateTimeOffset(2026, 9, 5, 10, 0, 0, TimeSpan.Zero);
        var time = new ManualTimeProvider(startUtc);
        var dispatcher = new RecordingRawTransportDispatcher();

        await using ServiceProvider provider = BuildSqlServerProvider(
            testDb.ConnectionString,
            time,
            dispatcher,
            enableRetryOnFailure: true,
            queryMessageLimit: 10);
        await EnsureCreatedAsync(provider, TestContext.CancellationToken);

        Guid messageId = Guid.CreateVersion7();

        // 1. InboxConsumeFilter with EnableRetryOnFailure().
        await using (AsyncServiceScope consumeScope = provider.CreateAsyncScope())
        {
            var filter = consumeScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var db = consumeScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var outgoingScope = consumeScope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            var context = new StubConsumeContext(messageId, "retry-strategy-ep");

            await filter.InvokeAsync(context, async (_, ct) =>
            {
                db.Orders.Add(new TestOrderEntity { OrderNumber = "RETRY-STRAT-OK" });
                await outgoingScope.CurrentSink!.CaptureAsync(CreatePreparedEnvelope(), ct);
            }, TestContext.CancellationToken);
        }

        // 2. OutboxDeliveryService with EnableRetryOnFailure().
        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));
        Assert.HasCount(1, dispatcher.PublishBatches);

        // 3. InboxCleanupService with EnableRetryOnFailure().
        time.Advance(TimeSpan.FromDays(8));
        var cleanup = provider.GetRequiredService<InboxCleanupService<OutboxTestDbContext>>();
        (int inboxPurged, int outboxPurged) = await cleanup.PurgeOnceAsync(TestContext.CancellationToken);

        Assert.AreEqual(1, inboxPurged);
        Assert.AreEqual(1, outboxPurged);

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Orders.CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(0, await verifyDb.Set<InboxState>().CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(0, await verifyDb.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
    }

    private static ServiceProvider BuildSqlServerProvider(
        string connectionString,
        TimeProvider timeProvider,
        IRawBrokerTransportDispatcher dispatcher,
        bool enableRetryOnFailure,
        int queryMessageLimit,
        IInterceptor[]? interceptors = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(timeProvider);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<OutboxTestDbContext>(options =>
        {
            options.UseSqlServer(connectionString, sql =>
            {
                if (enableRetryOnFailure)
                {
                    sql.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromSeconds(2), errorNumbersToAdd: null);
                }
            });

            if (interceptors is { Length: > 0 })
            {
                options.AddInterceptors(interceptors);
            }
        });
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseSqlServer();
                o.QueryMessageLimit = queryMessageLimit;
                o.LockDuration = TimeSpan.FromSeconds(30);
                o.DuplicateDetectionWindow = TimeSpan.FromDays(3);
                o.OutboxRetentionWindow = TimeSpan.FromDays(7);
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
        });

        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    private static async Task EnsureCreatedAsync(ServiceProvider provider, CancellationToken cancellationToken)
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    private static OutboxMessage CreatePendingMessage(Guid messageId, DateTime createdAtUtc) => new()
    {
        MessageId = messageId,
        OperationKind = OutboxOperationKind.Publish,
        EndpointName = string.Empty,
        PrimaryMessageType = "urn:message:test:event",
        MessageTypesJson = "[\"urn:message:test:event\"]",
        EnvelopeJsonUtf8 = "{}"u8.ToArray(),
        CreatedAtUtc = createdAtUtc,
    };

    private static PreparedOutgoingEnvelope CreatePreparedEnvelope() => new(
        MessageId: Guid.CreateVersion7(),
        OperationKind: BrokerOutgoingOperationKind.Publish,
        EndpointName: string.Empty,
        PartitionKey: null,
        PrimaryMessageType: "urn:message:test:event",
        MessageTypes: ["urn:message:test:event"],
        EnvelopeJsonUtf8: "{}"u8.ToArray(),
        CreatedAtUtc: DateTimeOffset.UtcNow);

    private static async Task<bool> WaitForBlockedSessionAsync(
        string connectionString,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        long deadlineTicks = Stopwatch.GetTimestamp() + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        while (Stopwatch.GetTimestamp() < deadlineTicks)
        {
            await using var command = new SqlCommand(
                "SELECT COUNT(*) FROM sys.dm_exec_requests WHERE database_id = DB_ID() AND blocking_session_id <> 0 AND wait_type LIKE 'LCK%';",
                connection);

            int blockedCount = Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture);
            if (blockedCount > 0)
            {
                return true;
            }

            await Task.Delay(25, cancellationToken).ConfigureAwait(false);
        }

        return false;
    }

    private sealed class InboxRaceCoordinatorInterceptor : DbCommandInterceptor
    {
        private readonly TaskCompletionSource _bothSelected = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private Task? _winnerEntered;
        private int _armed;
        private int _selectCount;
        private int _insertCount;
        private int _sawUniqueConstraintConflict;

        public bool SawUniqueConstraintConflict => Volatile.Read(ref _sawUniqueConstraintConflict) == 1;

        public void Arm(Task winnerEntered)
        {
            _winnerEntered = winnerEntered;
            Volatile.Write(ref _armed, 1);
        }

        public override async ValueTask<DbDataReader> ReaderExecutedAsync(
            DbCommand command,
            CommandExecutedEventData eventData,
            DbDataReader result,
            CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref _armed) == 1
                && command.CommandText.Contains("SELECT", StringComparison.OrdinalIgnoreCase)
                && command.CommandText.Contains("InboxStates", StringComparison.OrdinalIgnoreCase))
            {
                int seen = Interlocked.Increment(ref _selectCount);
                if (seen == 2)
                {
                    _bothSelected.TrySetResult();
                }
                else if (seen == 1)
                {
                    await _bothSelected.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken).ConfigureAwait(false);
                }
            }

            return result;
        }

        public override async ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command,
            CommandEventData eventData,
            InterceptionResult<DbDataReader> result,
            CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref _armed) == 1
                && command.CommandText.Contains("INSERT", StringComparison.OrdinalIgnoreCase)
                && command.CommandText.Contains("InboxStates", StringComparison.OrdinalIgnoreCase))
            {
                int attempt = Interlocked.Increment(ref _insertCount);
                if (attempt == 2 && _winnerEntered is not null)
                {
                    await _winnerEntered.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken).ConfigureAwait(false);
                }
            }

            return result;
        }

        public override Task CommandFailedAsync(
            DbCommand command,
            CommandErrorEventData eventData,
            CancellationToken cancellationToken = default)
        {
            if (eventData.Exception is SqlException { Number: 2601 or 2627 })
            {
                Interlocked.Exchange(ref _sawUniqueConstraintConflict, 1);
            }

            return Task.CompletedTask;
        }
    }

    private sealed class SaveChangesConflictObserver : SaveChangesInterceptor
    {
        private int _sawUniqueConstraintConflict;

        public bool SawUniqueConstraintConflict => Volatile.Read(ref _sawUniqueConstraintConflict) == 1;

        public override Task SaveChangesFailedAsync(
            DbContextErrorEventData eventData,
            CancellationToken cancellationToken = default)
        {
            if (eventData.Exception.GetBaseException() is SqlException { Number: 2601 or 2627 })
            {
                Interlocked.Exchange(ref _sawUniqueConstraintConflict, 1);
            }

            return Task.CompletedTask;
        }
    }
}
