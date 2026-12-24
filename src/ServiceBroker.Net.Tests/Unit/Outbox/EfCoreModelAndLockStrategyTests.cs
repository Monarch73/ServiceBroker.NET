using System.Data;
using System.Data.Common;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class EfCoreModelAndLockStrategyTests
{
    [TestMethod]
    public void AddServiceBrokerOutboxInboxEntities_AppliesDefaultTablesConstraintsAndFilteredIndexes()
    {
        using var context = CreateSqliteInMemoryContext(out SqliteConnection connection);
        using (connection)
        {
            IEntityType outboxType = context.Model.FindEntityType(typeof(OutboxMessage))!;
            IEntityType inboxType = context.Model.FindEntityType(typeof(InboxState))!;

            Assert.AreEqual("OutboxMessages", outboxType.GetTableName());
            Assert.IsNull(outboxType.GetSchema());
            Assert.AreEqual("InboxStates", inboxType.GetTableName());
            Assert.IsNull(inboxType.GetSchema());

            Assert.AreEqual(22, outboxType.GetProperties().Count());
            Assert.AreEqual(7, inboxType.GetProperties().Count());

            IIndex pendingIndex = outboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_OutboxMessages_Pending");
            Assert.AreEqual(OutboxModelOptions.DefaultPendingOutboxIndexFilter, pendingIndex.GetFilter());
            IIndex deliveredIndex = outboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_OutboxMessages_DeliveredAtUtc");
            Assert.AreEqual(OutboxModelOptions.DefaultDeliveredOutboxIndexFilter, deliveredIndex.GetFilter());
            IIndex lockedIndex = outboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_OutboxMessages_LockId");
            Assert.AreEqual(OutboxModelOptions.DefaultLockedOutboxIndexFilter, lockedIndex.GetFilter());
            IIndex scheduleTokenIndex = outboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_OutboxMessages_ScheduleTokenId");
            Assert.IsNull(scheduleTokenIndex.GetFilter());

            IIndex inboxUnique = inboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_InboxStates_MessageId_EndpointName");
            Assert.IsTrue(inboxUnique.IsUnique);
            IIndex inboxProcessed = inboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_InboxStates_ProcessedAtUtc");
            Assert.AreEqual(OutboxModelOptions.DefaultProcessedInboxIndexFilter, inboxProcessed.GetFilter());
            Assert.IsTrue(inboxType.FindProperty(nameof(InboxState.ConcurrencyToken))!.IsConcurrencyToken);
            Assert.AreEqual(256, inboxType.FindProperty(nameof(InboxState.EndpointName))!.GetMaxLength());
        }
    }

    [TestMethod]
    public void AddServiceBrokerOutboxInboxEntities_SupportsCustomSchemaTablesAndFilterOverrides()
    {
        using var context = CreateSqliteInMemoryContext(
            out SqliteConnection connection,
            opts =>
            {
                opts.Schema = "app";
                opts.OutboxTableName = "CustomOutbox";
                opts.InboxTableName = "CustomInbox";
                opts.PendingOutboxIndexFilter = "[DeliveredAtUtc] IS NULL";
                opts.DeliveredOutboxIndexFilter = "[DeliveredAtUtc] IS NOT NULL";
                opts.LockedOutboxIndexFilter = "[LockId] IS NOT NULL";
                opts.ProcessedInboxIndexFilter = "[ProcessedAtUtc] IS NOT NULL";
            });
        using (connection)
        {
            IEntityType outboxType = context.Model.FindEntityType(typeof(OutboxMessage))!;
            IEntityType inboxType = context.Model.FindEntityType(typeof(InboxState))!;

            Assert.AreEqual("app", outboxType.GetSchema());
            Assert.AreEqual("CustomOutbox", outboxType.GetTableName());
            Assert.AreEqual("app", inboxType.GetSchema());
            Assert.AreEqual("CustomInbox", inboxType.GetTableName());

            Assert.AreEqual(
                "[DeliveredAtUtc] IS NULL",
                outboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_OutboxMessages_Pending").GetFilter());
            Assert.AreEqual(
                "[ProcessedAtUtc] IS NOT NULL",
                inboxType.GetIndexes().Single(i => i.GetDatabaseName() == "IX_InboxStates_ProcessedAtUtc").GetFilter());
        }
    }

    [TestMethod]
    public void AddServiceBrokerOutboxInboxEntities_DisableFilteredIndexes_ClearsAllIndexFilters()
    {
        using var context = CreateSqliteInMemoryContext(
            out SqliteConnection connection,
            opts => opts.EnableFilteredIndexes = false);
        using (connection)
        {
            IEntityType outboxType = context.Model.FindEntityType(typeof(OutboxMessage))!;
            IEntityType inboxType = context.Model.FindEntityType(typeof(InboxState))!;

            Assert.IsTrue(outboxType.GetIndexes().All(static i => i.GetFilter() is null));
            Assert.IsTrue(inboxType.GetIndexes().All(static i => i.GetFilter() is null));
        }
    }

    [TestMethod]
    public void EnsureModelConfigured_WhenEntitiesMissing_ThrowsWithoutOpeningConnection()
    {
        var options = new DbContextOptionsBuilder<UnconfiguredDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;

        using var context = new UnconfiguredDbContext(options);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => EfCoreRelationalMetadataHelper.EnsureModelConfigured<UnconfiguredDbContext>(context));
        Assert.AreEqual(ConnectionState.Closed, context.Database.GetDbConnection().State);
    }

    [TestMethod]
    public void SqlServerOutboxLockStrategy_BuildClaimSql_DelimitsIdentifiersAndParameterizesValues()
    {
        var options = new DbContextOptionsBuilder<OutboxTestDbContext>()
            .UseSqlServer("Server=localhost;Database=Dummy;Integrated Security=true;TrustServerCertificate=true;")
            .Options;

        using var context = new OutboxTestDbContext(
            options,
            opts =>
            {
                opts.Schema = "messaging";
                opts.OutboxTableName = "Outbox";
            });

        string sql = SqlServerOutboxLockStrategy.BuildClaimSql(context);

        StringAssert.Contains(sql, "[messaging].[Outbox]");
        StringAssert.Contains(sql, "WITH (UPDLOCK, READPAST, ROWLOCK)");
        StringAssert.Contains(sql, "SELECT TOP (@limit)");
        StringAssert.Contains(sql, "[SequenceNumber]");
        StringAssert.Contains(sql, "[DeliveredAtUtc] IS NULL");
        StringAssert.Contains(sql, "@now");
        StringAssert.Contains(sql, "@lockId");
        StringAssert.Contains(sql, "@lockedUntil");
        StringAssert.Contains(sql, "OUTPUT INSERTED.[SequenceNumber]");
        StringAssert.Contains(sql, "INSERTED.[LastError]");
        StringAssert.Contains(sql, "INSERTED.[EnvelopeJsonUtf8]");
    }

    [TestMethod]
    public void PostgresOutboxLockStrategy_BuildClaimSql_UsesSkipLockedAndDelimitedIdentifiers()
    {
        using var context = CreateSqliteInMemoryContext(
            out SqliteConnection connection,
            opts =>
            {
                opts.Schema = "messaging";
                opts.OutboxTableName = "Outbox";
            });
        using (connection)
        {
            string sql = PostgresOutboxLockStrategy.BuildClaimSql(context);

            StringAssert.Contains(sql, "\"messaging\".\"Outbox\"");
            StringAssert.Contains(sql, "FOR UPDATE SKIP LOCKED");
            StringAssert.Contains(sql, "LIMIT @limit");
            StringAssert.Contains(sql, "\"SequenceNumber\"");
            StringAssert.Contains(sql, "\"DeliveredAtUtc\" IS NULL");
            StringAssert.Contains(sql, "@now");
            StringAssert.Contains(sql, "@lockId");
            StringAssert.Contains(sql, "@lockedUntil");
            StringAssert.Contains(sql, "RETURNING o.\"SequenceNumber\"");
            StringAssert.Contains(sql, "o.\"LastError\"");
            StringAssert.Contains(sql, "o.\"EnvelopeJsonUtf8\"");
        }
    }

    [TestMethod]
    public void AutoDetectOutboxLockStrategy_SelectsExpectedProviderStrategy()
    {
        Assert.IsInstanceOfType<SqlServerOutboxLockStrategy>(
            AutoDetectOutboxLockStrategy.ResolveStrategy(AutoDetectOutboxLockStrategy.SqlServerProviderName));
        Assert.IsInstanceOfType<PostgresOutboxLockStrategy>(
            AutoDetectOutboxLockStrategy.ResolveStrategy(AutoDetectOutboxLockStrategy.PostgresProviderName));
        Assert.IsInstanceOfType<GenericOutboxLockStrategy>(
            AutoDetectOutboxLockStrategy.ResolveStrategy("Microsoft.EntityFrameworkCore.Sqlite"));
        Assert.IsInstanceOfType<GenericOutboxLockStrategy>(
            AutoDetectOutboxLockStrategy.ResolveStrategy(null));
    }

    [TestMethod]
    public void EfCoreUniqueConstraintDetector_RecognizesKnownProvidersAndRejectsOthers()
    {
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("sql2601", new FakeNumberDbException(2601))));
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("sql2627", new FakeNumberDbException(2627))));
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("mysql1062", new FakeNumberDbException(1062))));
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("pg23505", new FakeSqlStateDbException("23505"))));
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("sqlite1555", new FakeSqliteDbException(sqliteErrorCode: 0, extendedCode: 1555))));
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("sqlite2067", new FakeSqliteDbException(sqliteErrorCode: 0, extendedCode: 2067))));
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("sqlite19", new FakeSqliteDbException(sqliteErrorCode: 19, extendedCode: 0))));
        Assert.IsTrue(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("nested", new InvalidOperationException("wrapper", new FakeSqlStateDbException("23505")))));

        Assert.IsFalse(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("sql-timeout", new FakeNumberDbException(-2))));
        Assert.IsFalse(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("pg-deadlock", new FakeSqlStateDbException("40P01"))));
        Assert.IsFalse(EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(
            new DbUpdateException("non-db", new InvalidOperationException("boom"))));
    }

    [TestMethod]
    public void EntityFrameworkOutboxConfigurator_ValidatesOptionBounds()
    {
        var configurator = new EntityFrameworkOutboxConfigurator();
        configurator.UseSqlServer();
        Assert.AreEqual(OutboxLockStrategyKind.SqlServer, configurator.BuildOptions().LockStrategyKind);

        configurator.UsePostgres();
        Assert.AreEqual(OutboxLockStrategyKind.Postgres, configurator.BuildOptions().LockStrategyKind);

        configurator.UseGenericPolling();
        Assert.AreEqual(OutboxLockStrategyKind.Generic, configurator.BuildOptions().LockStrategyKind);

        configurator.UseLockStrategy<GenericOutboxLockStrategy>();
        EfCoreOutboxOptions customOptions = configurator.BuildOptions();
        Assert.AreEqual(OutboxLockStrategyKind.Custom, customOptions.LockStrategyKind);
        Assert.AreEqual(typeof(GenericOutboxLockStrategy), customOptions.CustomLockStrategyType);

        configurator.QueryDelay = TimeSpan.Zero;
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(configurator.BuildOptions);

        configurator.QueryDelay = TimeSpan.FromSeconds(1);
        configurator.QueryMessageLimit = 0;
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(configurator.BuildOptions);

        configurator.QueryMessageLimit = 100;
        configurator.DeliveryRetryMaxDelay = TimeSpan.FromMilliseconds(500);
        configurator.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(1);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(configurator.BuildOptions);
    }

    [TestMethod]
    public async Task GenericOutboxLockStrategy_ClaimsDisjointBatchesConcurrentlyAndHonorsEligibility()
    {
        string dbPath = Path.Combine(Path.GetTempPath(), $"sb-outbox-wave2-{Guid.NewGuid():N}.db");
        string connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = dbPath,
            Pooling = false,
            DefaultTimeout = 30,
        }.ToString();

        var dbOptions = new DbContextOptionsBuilder<OutboxTestDbContext>()
            .UseSqlite(connectionString)
            .Options;

        var nowUtc = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc);
        var lockedUntilUtc = nowUtc.AddSeconds(30);

        try
        {
            await using (var setup = new OutboxTestDbContext(dbOptions))
            {
                await setup.Database.EnsureCreatedAsync();
                await setup.Database.ExecuteSqlRawAsync("PRAGMA journal_mode=WAL;");

                for (int i = 0; i < 6; i++)
                {
                    setup.Set<OutboxMessage>().Add(CreateMessage(nowUtc.AddSeconds(i)));
                }

                // Not eligible: future retry backoff
                OutboxMessage futureBackoff = CreateMessage(nowUtc);
                futureBackoff.NextAttemptAtUtc = nowUtc.AddMinutes(5);
                setup.Set<OutboxMessage>().Add(futureBackoff);

                // Not eligible: active lease held by another worker
                OutboxMessage activeLease = CreateMessage(nowUtc);
                activeLease.LockId = Guid.CreateVersion7();
                activeLease.LockedUntilUtc = nowUtc.AddMinutes(2);
                setup.Set<OutboxMessage>().Add(activeLease);

                // Not eligible: already delivered
                OutboxMessage delivered = CreateMessage(nowUtc);
                delivered.DeliveredAtUtc = nowUtc.AddSeconds(-1);
                setup.Set<OutboxMessage>().Add(delivered);

                // Eligible: expired lease from a crashed worker
                OutboxMessage expiredLease = CreateMessage(nowUtc);
                expiredLease.LockId = Guid.CreateVersion7();
                expiredLease.LockedUntilUtc = nowUtc.AddSeconds(-1);
                setup.Set<OutboxMessage>().Add(expiredLease);

                await setup.SaveChangesAsync();
            }

            var strategy = new GenericOutboxLockStrategy();
            Guid lockA = Guid.CreateVersion7();
            Guid lockB = Guid.CreateVersion7();

            Task<IReadOnlyList<OutboxMessage>> workerA = Task.Run(async () =>
            {
                await using var ctx = new OutboxTestDbContext(dbOptions);
                return await strategy.ClaimPendingBatchAsync(ctx, lockA, limit: 4, nowUtc, lockedUntilUtc);
            });

            Task<IReadOnlyList<OutboxMessage>> workerB = Task.Run(async () =>
            {
                await using var ctx = new OutboxTestDbContext(dbOptions);
                return await strategy.ClaimPendingBatchAsync(ctx, lockB, limit: 4, nowUtc, lockedUntilUtc);
            });

            IReadOnlyList<OutboxMessage>[] results = await Task.WhenAll(workerA, workerB);

            AssertSequenceOrdered(results[0]);
            AssertSequenceOrdered(results[1]);

            var claimedA = results[0].Select(static m => m.SequenceNumber).ToHashSet();
            var claimedB = results[1].Select(static m => m.SequenceNumber).ToHashSet();

            Assert.AreEqual(0, claimedA.Intersect(claimedB).Count(), "Workers must claim disjoint rows.");
            Assert.IsGreaterThanOrEqualTo(4, claimedA.Count + claimedB.Count, "At least one full batch of 4 eligible rows should be claimed concurrently.");

            // GenericOutboxLockStrategy uses optimistic concurrency (not READPAST), so when two SQLite workers
            // select the same top-4 candidate IDs, the loser may win 0 rows until a subsequent poll cycle.
            await using var followUp = new OutboxTestDbContext(dbOptions);
            IReadOnlyList<OutboxMessage> remaining = await strategy.ClaimPendingBatchAsync(followUp, Guid.CreateVersion7(), limit: 10, nowUtc, lockedUntilUtc);
            AssertSequenceOrdered(remaining);

            var claimedC = remaining.Select(static m => m.SequenceNumber).ToHashSet();
            Assert.AreEqual(0, claimedC.Intersect(claimedA).Count(), "Follow-up claim must not re-claim worker A rows.");
            Assert.AreEqual(0, claimedC.Intersect(claimedB).Count(), "Follow-up claim must not re-claim worker B rows.");
            Assert.AreEqual(7, claimedA.Count + claimedB.Count + claimedC.Count, "All 7 eligible rows (6 fresh + 1 expired lease) should be claimed.");

            IReadOnlyList<OutboxMessage> exhausted = await strategy.ClaimPendingBatchAsync(followUp, Guid.CreateVersion7(), limit: 10, nowUtc, lockedUntilUtc);
            Assert.AreEqual(0, exhausted.Count, "No ineligible rows (future backoff, active lease, or delivered) should be claimed.");
        }
        finally
        {
            TryDeleteTempSqliteFiles(dbPath);
        }
    }

    [TestMethod]
    public async Task EfCoreOutboxStore_AndInboxStore_SupportLifecycleRedactionAndBoundedPurge()
    {
        using var context = CreateSqliteInMemoryContext(out SqliteConnection connection);
        using (connection)
        {
            await context.Database.EnsureCreatedAsync();

            var nowUtc = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
            var outboxStore = new EfCoreOutboxStore<OutboxTestDbContext>(context, new GenericOutboxLockStrategy());
            var inboxStore = new EfCoreInboxStore<OutboxTestDbContext>(context);

            // Seed 3 pending outbox messages
            for (int i = 0; i < 3; i++)
            {
                context.Set<OutboxMessage>().Add(CreateMessage(nowUtc.UtcDateTime.AddSeconds(i)));
            }

            // Seed 3 delivered outbox messages (2 old, 1 recent)
            OutboxMessage oldDelivered1 = CreateMessage(nowUtc.UtcDateTime.AddDays(-10));
            oldDelivered1.DeliveredAtUtc = nowUtc.UtcDateTime.AddDays(-10);
            OutboxMessage oldDelivered2 = CreateMessage(nowUtc.UtcDateTime.AddDays(-9));
            oldDelivered2.DeliveredAtUtc = nowUtc.UtcDateTime.AddDays(-9);
            OutboxMessage recentDelivered = CreateMessage(nowUtc.UtcDateTime.AddDays(-1));
            recentDelivered.DeliveredAtUtc = nowUtc.UtcDateTime.AddDays(-1);
            context.Set<OutboxMessage>().AddRange(oldDelivered1, oldDelivered2, recentDelivered);

            // Seed inbox rows (2 old processed, 1 recent processed, 1 unprocessed)
            var processedMessageId = Guid.CreateVersion7();
            context.Set<InboxState>().AddRange(
                new InboxState
                {
                    MessageId = processedMessageId,
                    EndpointName = "orders",
                    ReceivedAtUtc = nowUtc.UtcDateTime.AddDays(-5),
                    ProcessedAtUtc = nowUtc.UtcDateTime.AddDays(-5),
                    ConcurrencyToken = Guid.CreateVersion7(),
                },
                new InboxState
                {
                    MessageId = Guid.CreateVersion7(),
                    EndpointName = "orders",
                    ReceivedAtUtc = nowUtc.UtcDateTime.AddDays(-4),
                    ProcessedAtUtc = nowUtc.UtcDateTime.AddDays(-4),
                    ConcurrencyToken = Guid.CreateVersion7(),
                },
                new InboxState
                {
                    MessageId = Guid.CreateVersion7(),
                    EndpointName = "orders",
                    ReceivedAtUtc = nowUtc.UtcDateTime.AddHours(-2),
                    ProcessedAtUtc = nowUtc.UtcDateTime.AddHours(-2),
                    ConcurrencyToken = Guid.CreateVersion7(),
                },
                new InboxState
                {
                    MessageId = Guid.CreateVersion7(),
                    EndpointName = "orders",
                    ReceivedAtUtc = nowUtc.UtcDateTime.AddDays(-10),
                    ProcessedAtUtc = null,
                    ConcurrencyToken = Guid.CreateVersion7(),
                });

            await context.SaveChangesAsync();

            // Claim all 3 pending rows
            Guid lockId = Guid.CreateVersion7();
            Guid wrongLockId = Guid.CreateVersion7();
            IReadOnlyList<OutboxMessageRecord> claimed = await outboxStore.ClaimBatchAsync(
                lockId,
                limit: 10,
                nowUtc,
                TimeSpan.FromSeconds(30));

            Assert.AreEqual(3, claimed.Count);
            Assert.AreEqual(TimeSpan.Zero, claimed[0].CreatedAtUtc.Offset);

            long deliveredSeq = claimed[0].SequenceNumber;
            long failedSeq = claimed[1].SequenceNumber;
            long releasedSeq = claimed[2].SequenceNumber;

            // Wrong lockId must be ignored
            await outboxStore.MarkDeliveredAsync([deliveredSeq], wrongLockId, nowUtc);
            await outboxStore.RecordDeliveryFailureAsync([failedSeq], wrongLockId, "ignored", nowUtc.AddSeconds(5));
            await outboxStore.ReleaseLockAsync([releasedSeq], wrongLockId);

            // Correct lockId transitions
            await outboxStore.MarkDeliveredAsync([deliveredSeq], lockId, nowUtc.AddSeconds(1));

            string secretError = $"Server=db;Password=SuperSecretValue!;{new string('x', 2500)}";
            await outboxStore.RecordDeliveryFailureAsync([failedSeq], lockId, secretError, nowUtc.AddSeconds(15));

            await outboxStore.ReleaseLockAsync([releasedSeq], lockId);

            context.ChangeTracker.Clear();

            OutboxMessage deliveredEntity = await context.Set<OutboxMessage>().FindAsync(deliveredSeq) ?? throw new AssertFailedException();
            Assert.IsNotNull(deliveredEntity.DeliveredAtUtc);
            Assert.IsNull(deliveredEntity.LockId);
            Assert.IsNull(deliveredEntity.LockedUntilUtc);

            OutboxMessage failedEntity = await context.Set<OutboxMessage>().FindAsync(failedSeq) ?? throw new AssertFailedException();
            Assert.AreEqual(1, failedEntity.AttemptCount);
            Assert.IsNull(failedEntity.LockId);
            Assert.IsNull(failedEntity.LockedUntilUtc);
            Assert.AreEqual(nowUtc.UtcDateTime.AddSeconds(15), DateTime.SpecifyKind(failedEntity.NextAttemptAtUtc!.Value, DateTimeKind.Utc));
            Assert.IsNotNull(failedEntity.LastError);
            Assert.AreEqual(OutboxMessageEntityTypeConfiguration.LastErrorMaxLength, failedEntity.LastError.Length);
            Assert.IsFalse(failedEntity.LastError.Contains("SuperSecretValue!", StringComparison.Ordinal));
            StringAssert.Contains(failedEntity.LastError, SensitiveDataRedactor.RedactedPlaceholder);

            OutboxMessage releasedEntity = await context.Set<OutboxMessage>().FindAsync(releasedSeq) ?? throw new AssertFailedException();
            Assert.AreEqual(0, releasedEntity.AttemptCount);
            Assert.IsNull(releasedEntity.LockId);
            Assert.IsNull(releasedEntity.LockedUntilUtc);
            Assert.IsNull(releasedEntity.DeliveredAtUtc);

            // Bounded outbox purge (batch size 1 out of 2 eligible)
            int firstOutboxPurge = await outboxStore.PurgeDeliveredAsync(nowUtc.AddDays(-7), batchSize: 1);
            Assert.AreEqual(1, firstOutboxPurge);
            int secondOutboxPurge = await outboxStore.PurgeDeliveredAsync(nowUtc.AddDays(-7), batchSize: 10);
            Assert.AreEqual(1, secondOutboxPurge);
            int remainingOutbox = await context.Set<OutboxMessage>().CountAsync();
            Assert.AreEqual(4, remainingOutbox, "Pending (3) + recent delivered (1) must remain.");

            // Inbox lookup & bounded purge
            InboxStateRecord? found = await inboxStore.FindAsync(processedMessageId, "orders");
            Assert.IsNotNull(found);
            Assert.AreEqual(TimeSpan.Zero, found.ReceivedAtUtc.Offset);
            Assert.IsNull(await inboxStore.FindAsync(processedMessageId, "other-endpoint"));

            int firstInboxPurge = await inboxStore.PurgeExpiredAsync(nowUtc.AddDays(-3), batchSize: 1);
            Assert.AreEqual(1, firstInboxPurge);
            int secondInboxPurge = await inboxStore.PurgeExpiredAsync(nowUtc.AddDays(-3), batchSize: 10);
            Assert.AreEqual(1, secondInboxPurge);
            int remainingInbox = await context.Set<InboxState>().CountAsync();
            Assert.AreEqual(2, remainingInbox, "Recent processed (1) + unprocessed (1) must remain.");
        }
    }

    private static OutboxTestDbContext CreateSqliteInMemoryContext(
        out SqliteConnection connection,
        Action<OutboxModelOptions>? configureOutboxModel = null)
    {
        connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();

        var options = new DbContextOptionsBuilder<OutboxTestDbContext>()
            .UseSqlite(connection)
            .ReplaceService<IModelCacheKeyFactory, KeyedModelCacheKeyFactory>()
            .Options;

        string? cacheKey = configureOutboxModel is null ? "default" : Guid.NewGuid().ToString("N");
        return new OutboxTestDbContext(options, configureOutboxModel, cacheKey);
    }

    private static OutboxMessage CreateMessage(DateTime createdAtUtc) => new()
    {
        MessageId = Guid.CreateVersion7(),
        OperationKind = OutboxOperationKind.Publish,
        EndpointName = string.Empty,
        PrimaryMessageType = "urn:sb:test:OrderCreated",
        MessageTypesJson = "[\"urn:sb:test:OrderCreated\"]",
        EnvelopeJsonUtf8 = "{}"u8.ToArray(),
        CreatedAtUtc = createdAtUtc,
    };

    private static void AssertSequenceOrdered(IReadOnlyList<OutboxMessage> rows)
    {
        for (int i = 1; i < rows.Count; i++)
        {
            Assert.IsLessThan(rows[i].SequenceNumber, rows[i - 1].SequenceNumber);
        }
    }

    private static void TryDeleteTempSqliteFiles(string dbPath)
    {
        foreach (string candidate in new[] { dbPath, $"{dbPath}-wal", $"{dbPath}-shm" })
        {
            try
            {
                if (File.Exists(candidate))
                {
                    File.Delete(candidate);
                }
            }
            catch (IOException)
            {
                // Best-effort cleanup for transient OS file handle release.
            }
        }
    }

    private sealed class KeyedModelCacheKeyFactory : IModelCacheKeyFactory
    {
        public object Create(DbContext context, bool designTime) =>
            context is OutboxTestDbContext testContext
                ? (context.GetType(), designTime, testContext.ModelCacheKey)
                : (context.GetType(), designTime);
    }

    private sealed class UnconfiguredDbContext(DbContextOptions<UnconfiguredDbContext> options)
        : DbContext(options);

    private sealed class FakeNumberDbException(int number) : DbException("fake-number-error")
    {
        public int Number { get; } = number;
    }

    private sealed class FakeSqlStateDbException(string sqlState) : DbException("fake-sqlstate-error")
    {
        public override string? SqlState { get; } = sqlState;
    }

    private sealed class FakeSqliteDbException(int sqliteErrorCode, int extendedCode) : DbException("fake-sqlite-error")
    {
        public int SqliteErrorCode { get; } = sqliteErrorCode;

        public int SqliteExtendedErrorCode { get; } = extendedCode;
    }
}
