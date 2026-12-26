using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Exceptions;
using ServiceBroker.Net.Sagas.Persistence;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit.Sagas;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class EntityFrameworkSagaRepositoryTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void LockStrategies_GenerateDelimitedSql_WithCustomSchemaAndTable()
    {
        using SqliteConnection connection = CreateOpenSqliteConnection();
        var options = new DbContextOptionsBuilder<CustomSchemaSagaDbContext>()
            .UseSqlite(connection)
            .Options;
        using var context = new CustomSchemaSagaDbContext(options);

        string sqlServerSql = SqlServerSagaLockStrategy.BuildLoadForUpdateSql<TestSagaState>(context);
        string postgresSql = PostgresSagaLockStrategy.BuildLoadForUpdateSql<TestSagaState>(context);

        StringAssert.Contains(sqlServerSql, "WITH (UPDLOCK, ROWLOCK)");
        StringAssert.Contains(sqlServerSql, "\"sagas\".\"OrderSagas\"");
        StringAssert.Contains(sqlServerSql, "\"CorrelationId\" = @p0");

        StringAssert.Contains(postgresSql, "FOR UPDATE");
        StringAssert.Contains(postgresSql, "\"sagas\".\"OrderSagas\"");
        StringAssert.Contains(postgresSql, "\"CorrelationId\" = @p0");
    }

    [TestMethod]
    public void AutoDetectSagaLockStrategy_ResolvesExpectedProviderStrategies()
    {
        Assert.IsInstanceOfType<SqlServerSagaLockStrategy>(
            AutoDetectSagaLockStrategy.ResolveStrategy(AutoDetectSagaLockStrategy.SqlServerProviderName));
        Assert.IsInstanceOfType<PostgresSagaLockStrategy>(
            AutoDetectSagaLockStrategy.ResolveStrategy(AutoDetectSagaLockStrategy.PostgresProviderName));
        Assert.IsInstanceOfType<GenericSagaLockStrategy>(
            AutoDetectSagaLockStrategy.ResolveStrategy("Microsoft.EntityFrameworkCore.Sqlite"));
        Assert.IsInstanceOfType<GenericSagaLockStrategy>(
            AutoDetectSagaLockStrategy.ResolveStrategy(null));
    }

    [TestMethod]
    public void ModelBuilderAndSagaClassMap_ConfigureIdenticalSchemaConstraints()
    {
        using SqliteConnection extConnection = CreateOpenSqliteConnection();
        using SqliteConnection mapConnection = CreateOpenSqliteConnection();

        var extOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(extConnection)
            .Options;
        var mapOptions = new DbContextOptionsBuilder<ClassMapSagaDbContext>()
            .UseSqlite(mapConnection)
            .Options;

        using var extensionContext = new TestSagaDbContext(extOptions);
        using var classMapContext = new ClassMapSagaDbContext(mapOptions);

        IEntityType extType = extensionContext.Model.FindEntityType(typeof(TestSagaState))!;
        IEntityType mapType = classMapContext.Model.FindEntityType(typeof(TestSagaState))!;

        Assert.AreEqual(extType.GetTableName(), mapType.GetTableName());
        Assert.AreEqual(extType.GetSchema(), mapType.GetSchema());

        IProperty extKey = extType.FindProperty(nameof(ISagaState.CorrelationId))!;
        IProperty mapKey = mapType.FindProperty(nameof(ISagaState.CorrelationId))!;
        Assert.AreEqual(ValueGenerated.Never, extKey.ValueGenerated);
        Assert.AreEqual(ValueGenerated.Never, mapKey.ValueGenerated);
        Assert.IsTrue(extKey.IsPrimaryKey());
        Assert.IsTrue(mapKey.IsPrimaryKey());

        IProperty extState = extType.FindProperty(nameof(ISagaState.CurrentState))!;
        IProperty mapState = mapType.FindProperty(nameof(ISagaState.CurrentState))!;
        Assert.AreEqual(SagaModelOptions<TestSagaState>.DefaultCurrentStateMaxLength, extState.GetMaxLength());
        Assert.AreEqual(SagaModelOptions<TestSagaState>.DefaultCurrentStateMaxLength, mapState.GetMaxLength());
        Assert.IsFalse(extState.IsNullable);
        Assert.IsFalse(mapState.IsNullable);

        IProperty extVersion = extType.FindProperty(nameof(ISagaState.Version))!;
        IProperty mapVersion = mapType.FindProperty(nameof(ISagaState.Version))!;
        Assert.IsTrue(extVersion.IsConcurrencyToken);
        Assert.IsTrue(mapVersion.IsConcurrencyToken);

        string expectedIndexName = $"IX_{extType.GetTableName()}_CurrentState";
        Assert.IsTrue(extType.GetIndexes().Any(i => i.GetDatabaseName() == expectedIndexName));
        Assert.IsTrue(mapType.GetIndexes().Any(i => i.GetDatabaseName() == expectedIndexName));

        // Confirm custom subclass mapping in SagaClassMap ran.
        Assert.AreEqual(128, mapType.FindProperty(nameof(TestSagaState.ExternalKey))!.GetMaxLength());
    }

    [TestMethod]
    public void EntityFrameworkSagaRepository_WhenEntityNotMapped_ThrowsConfigurationExceptionWithoutOpeningConnection()
    {
        var dbOptions = new DbContextOptionsBuilder<UnmappedDbContext>()
            .UseSqlite("Data Source=:memory:")
            .Options;

        using var dbContext = new UnmappedDbContext(dbOptions);
        var services = new ServiceCollection();
        using ServiceProvider provider = services.BuildServiceProvider();

        var registration = new SagaLockStrategyRegistration<TestSagaState, UnmappedDbContext>(
            new GenericSagaLockStrategy(),
            new EfCoreSagaRepositoryOptions());

        ServiceBrokerConfigurationException ex = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            new EntityFrameworkSagaRepository<TestSagaState, UnmappedDbContext>(
                dbContext,
                registration,
                provider));

        StringAssert.Contains(ex.Message, nameof(TestSagaState));
        StringAssert.Contains(ex.Message, nameof(UnmappedDbContext));
        Assert.AreEqual(ConnectionState.Closed, dbContext.Database.GetDbConnection().State);
    }

    [TestMethod]
    public async Task EntityFrameworkSagaRepository_CorrelateBy_UsesParameterizedSqlAndTreatsNullAsMissing()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var capturedCommands = new ConcurrentQueue<(string Sql, string[] ParameterValues)>();
        var interceptor = new SqlCapturingInterceptor(capturedCommands);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<TestSagaDbContext>(o => o.UseSqlite(connection).AddInterceptors(interceptor));
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddSagaStateMachine<ExternalKeySagaStateMachine, TestSagaState>()
                .EntityFrameworkRepository<TestSagaState, TestSagaDbContext>();
            cfg.ConfigureEndpoints();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        const string secretKey = "EXT-PARAM-9876";
        await harness.Bus.PublishAsync(new StartByExternalKeyEvent(secretKey, 42m), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await WaitForSagaCountAsync<TestSagaState>(provider, 1, TestContext.CancellationToken));

        capturedCommands.Clear();

        await harness.Bus.PublishAsync(new CompleteByExternalKeyEvent(secretKey), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await WaitForSagaStateAsync<TestSagaState>(provider, s => s.CurrentState == "Completed", TestContext.CancellationToken));

        bool foundParameterizedQuery = capturedCommands.Any(cmd =>
            cmd.Sql.Contains("ExternalKey", StringComparison.Ordinal)
            && !cmd.Sql.Contains(secretKey, StringComparison.Ordinal)
            && cmd.ParameterValues.Any(v => v == secretKey));

        Assert.IsTrue(foundParameterizedQuery, "Expected CorrelateBy query to use a SQL parameter instead of an inline literal.");

        // Null correlation key must be treated as missing rather than matching IS NULL.
        Guid nullMatchId = Guid.CreateVersion7();
        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<TestSagaDbContext>();
            db.Set<TestSagaState>().Add(new TestSagaState
            {
                CorrelationId = nullMatchId,
                CurrentState = "AwaitingCompletion",
                Version = 1,
                ExternalKey = null,
            });
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        await harness.Bus.PublishAsync(new CompleteByExternalKeyEvent(null), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await harness.Consumed.AnyAsync<CompleteByExternalKeyEvent>(
            static m => m.ExternalKey is null,
            TestContext.CancellationToken));

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var query = verifyScope.ServiceProvider.GetRequiredService<ISagaQueryRepository<TestSagaState>>();
            TestSagaState? nullRow = await query.FindByIdAsync(nullMatchId, TestContext.CancellationToken);
            Assert.IsNotNull(nullRow);
            Assert.AreEqual("AwaitingCompletion", nullRow.CurrentState);
        }

        await harness.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task EntityFrameworkSagaRepository_OptimisticRetry_HandlesUpdateConflictWithoutDuplicateOutgoing()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        Guid sagaId = Guid.CreateVersion7();

        var baseOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .Options;

        await using (var setup = new TestSagaDbContext(baseOptions))
        {
            await setup.Database.EnsureCreatedAsync(TestContext.CancellationToken);
            setup.Set<TestSagaState>().Add(new TestSagaState
            {
                CorrelationId = sagaId,
                CurrentState = "Active",
                Version = 1,
                Amount = 10m,
            });
            await setup.SaveChangesAsync(TestContext.CancellationToken);
        }

        // After attempt 1's real DbUpdateConcurrencyException triggers rollback on the shared SQLite connection,
        // durably commit the competing update so attempt 2 observes the winning writer's row.
        var afterRollback = new PostRollbackActionInterceptor(async ct =>
        {
            await using var competingDb = new TestSagaDbContext(baseOptions);
            TestSagaState row = await competingDb.Set<TestSagaState>()
                .SingleAsync(s => s.CorrelationId == sagaId, ct);
            row.Amount += 100m;
            row.Version++;
            await competingDb.SaveChangesAsync(ct);
        });

        var repoDbOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .AddInterceptors(afterRollback)
            .Options;

        var outgoingScope = new FakeConsumeOutgoingScope();
        var registration = new SagaLockStrategyRegistration<TestSagaState, TestSagaDbContext>(
            new GenericSagaLockStrategy(),
            new EfCoreSagaRepositoryOptions
            {
                ConcurrencyMode = SagaConcurrencyMode.Optimistic,
                MaxConcurrencyRetries = 3,
                RetryBaseDelay = TimeSpan.Zero,
                RetryMaxDelay = TimeSpan.Zero,
            });

        var services = new ServiceCollection();
        await using ServiceProvider provider = services.BuildServiceProvider();

        await using var repoDb = new TestSagaDbContext(repoDbOptions);
        var repository = new EntityFrameworkSagaRepository<TestSagaState, TestSagaDbContext>(
            repoDb,
            registration,
            provider,
            TimeProvider.System,
            outgoingScope);

        int attempts = 0;
        var plan = new SagaCorrelationPlan<TestSagaState, BumpAmountEvent>
        {
            MachineName = "Test",
            EventName = "Bump",
            UsesCorrelationId = true,
            CorrelationIdSelector = ctx => ctx.Message.Id,
            InitialStateName = "Initial",
            SetCurrentState = static (s, v) => s.CurrentState = v,
            InsertOnInitial = false,
            CanCreateInstance = false,
        };

        var consumeContext = new StubConsumeContext<BumpAmountEvent>(new BumpAmountEvent(sagaId, 5m));

        SagaExecutionResult result = await repository.SendAsync(
            plan,
            consumeContext,
            async (ctx, ct) =>
            {
                attempts++;
                outgoingScope.BufferedCount++;
                ctx.Instance.Amount += ctx.ConsumeContext.Message.Delta;

                // Simulate a competing writer updating the row before our first commit.
                if (attempts == 1)
                {
                    await using var competingDb = new TestSagaDbContext(baseOptions);
                    TestSagaState row = await competingDb.Set<TestSagaState>()
                        .SingleAsync(s => s.CorrelationId == sagaId, ct);
                    row.Amount += 100m;
                    row.Version++;
                    await competingDb.SaveChangesAsync(ct);
                }

                return new SagaExecutionResult
                {
                    Found = true,
                    ShouldPersist = true,
                    FromState = "Active",
                    ToState = "Active",
                    CorrelationId = sagaId,
                };
            },
            TestContext.CancellationToken);

        Assert.AreEqual(2, attempts);
        Assert.AreEqual(1, outgoingScope.ClearCount);
        Assert.AreEqual(1, outgoingScope.BufferedCount, "Retry must clear buffered outgoing before re-running behavior.");
        Assert.IsTrue(result.Found);

        TestSagaState? finalState = await repository.FindByIdAsync(sagaId, TestContext.CancellationToken);
        Assert.IsNotNull(finalState);
        Assert.AreEqual(115m, finalState.Amount);
        Assert.AreEqual(3, finalState.Version);
    }

    [TestMethod]
    public async Task EntityFrameworkSagaRepository_OptimisticRetry_HandlesInitialInsertPrimaryKeyRace()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        Guid sagaId = Guid.CreateVersion7();

        var baseOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .Options;

        await using (var setup = new TestSagaDbContext(baseOptions))
        {
            await setup.Database.EnsureCreatedAsync(TestContext.CancellationToken);
        }

        // After attempt 1's real SQLite PK unique violation triggers rollback on the shared connection,
        // durably commit the competing insert so attempt 2 observes and updates the existing row.
        var afterRollback = new PostRollbackActionInterceptor(async ct =>
        {
            await using var competingDb = new TestSagaDbContext(baseOptions);
            competingDb.Set<TestSagaState>().Add(new TestSagaState
            {
                CorrelationId = sagaId,
                CurrentState = "Active",
                Version = 1,
                Amount = 50m,
            });
            await competingDb.SaveChangesAsync(ct);
        });

        var repoDbOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .AddInterceptors(afterRollback)
            .Options;

        var outgoingScope = new FakeConsumeOutgoingScope();
        var registration = new SagaLockStrategyRegistration<TestSagaState, TestSagaDbContext>(
            new GenericSagaLockStrategy(),
            new EfCoreSagaRepositoryOptions
            {
                ConcurrencyMode = SagaConcurrencyMode.Optimistic,
                MaxConcurrencyRetries = 3,
                RetryBaseDelay = TimeSpan.Zero,
                RetryMaxDelay = TimeSpan.Zero,
            });

        await using ServiceProvider provider = new ServiceCollection().BuildServiceProvider();
        await using var repoDb = new TestSagaDbContext(repoDbOptions);
        var repository = new EntityFrameworkSagaRepository<TestSagaState, TestSagaDbContext>(
            repoDb,
            registration,
            provider,
            TimeProvider.System,
            outgoingScope);

        int attempts = 0;
        var plan = new SagaCorrelationPlan<TestSagaState, BumpAmountEvent>
        {
            MachineName = "Test",
            EventName = "CreateOrBump",
            UsesCorrelationId = true,
            CorrelationIdSelector = ctx => ctx.Message.Id,
            InitialStateName = "Initial",
            SetCurrentState = static (s, v) => s.CurrentState = v,
            InsertOnInitial = true,
            CanCreateInstance = true,
        };

        var consumeContext = new StubConsumeContext<BumpAmountEvent>(new BumpAmountEvent(sagaId, 7m));

        await repository.SendAsync(
            plan,
            consumeContext,
            async (ctx, ct) =>
            {
                attempts++;
                outgoingScope.BufferedCount++;
                ctx.Instance.CurrentState = "Active";
                ctx.Instance.Amount += ctx.ConsumeContext.Message.Delta;

                // Competing writer wins the initial INSERT race.
                if (attempts == 1)
                {
                    await using var competingDb = new TestSagaDbContext(baseOptions);
                    competingDb.Set<TestSagaState>().Add(new TestSagaState
                    {
                        CorrelationId = sagaId,
                        CurrentState = "Active",
                        Version = 1,
                        Amount = 50m,
                    });
                    await competingDb.SaveChangesAsync(ct);
                }

                return new SagaExecutionResult
                {
                    Found = true,
                    ShouldPersist = true,
                    WasCreated = ctx.IsNew,
                    FromState = ctx.IsNew ? "Initial" : "Active",
                    ToState = "Active",
                    CorrelationId = sagaId,
                };
            },
            TestContext.CancellationToken);

        Assert.AreEqual(2, attempts);
        Assert.AreEqual(1, outgoingScope.ClearCount);
        Assert.AreEqual(1, outgoingScope.BufferedCount);

        TestSagaState? finalState = await repository.FindByIdAsync(sagaId, TestContext.CancellationToken);
        Assert.IsNotNull(finalState);
        Assert.AreEqual(57m, finalState.Amount);
        Assert.AreEqual(2, finalState.Version);
    }

    [TestMethod]
    public async Task SetCompletedWhenFinalized_DeletesPersistedRow_AndSkipsInitialInsert()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<TestSagaDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddSagaStateMachine<DeleteOnFinalizeEfStateMachine, TestSagaState>()
                .EntityFrameworkRepository<TestSagaState, TestSagaDbContext>();
            cfg.ConfigureEndpoints();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureCreatedAsync(provider, TestContext.CancellationToken);
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        // Multi-step finalize deletes existing row.
        Guid multiStepId = Guid.CreateVersion7();
        await harness.Bus.PublishAsync(new StartSagaEvent(multiStepId, 20m), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await WaitForSagaStateAsync<TestSagaState>(provider, s => s.CorrelationId == multiStepId, TestContext.CancellationToken));

        await harness.Bus.PublishAsync(new FinishSagaEvent(multiStepId), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await WaitForSagaMissingAsync<TestSagaState>(provider, multiStepId, TestContext.CancellationToken));

        // Initial-to-final skips INSERT completely while still committing domain side-effects.
        Guid instantId = Guid.CreateVersion7();
        await harness.Bus.PublishAsync(new InstantFinalizeEvent(instantId, 99m), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await harness.Consumed.AnyAsync<InstantFinalizeEvent>(cancellationToken: TestContext.CancellationToken));
        Assert.IsTrue(await WaitForSagaMissingAsync<TestSagaState>(provider, instantId, TestContext.CancellationToken));

        await harness.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task AtomicSagaOutboxInbox_CommitsAtomicallyOnSuccess_AndRollsBackOnFault()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<TestSagaDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddEntityFrameworkOutbox<TestSagaDbContext>(o =>
            {
                o.UseGenericPolling();
                o.UseBusOutbox();
                o.DisableDeliveryService = true;
            });
            cfg.UseEntityFrameworkInbox<TestSagaDbContext>();
            cfg.AddSagaStateMachine<AtomicOutboxSagaStateMachine, TestSagaState>()
                .EntityFrameworkRepository<TestSagaState, TestSagaDbContext>();
            cfg.ConfigureEndpoints();
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureCreatedAsync(provider, TestContext.CancellationToken);
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        Guid successId = Guid.CreateVersion7();
        await harness.Bus.PublishAsync(new StartSagaEvent(successId, 55m), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await harness.Consumed.AnyAsync<StartSagaEvent>(cancellationToken: TestContext.CancellationToken));
        Assert.IsTrue(await WaitForSagaStateAsync<TestSagaState>(provider, s => s.CorrelationId == successId, TestContext.CancellationToken));

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<TestSagaDbContext>();
            Assert.AreEqual(1, await db.Set<TestSagaState>().CountAsync(s => s.CorrelationId == successId, TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(s => s.ProcessedAtUtc != null, TestContext.CancellationToken));
        }

        // Faulting event must roll back saga mutation, outbox message, and inbox state atomically.
        Guid faultId = Guid.CreateVersion7();
        await harness.Bus.PublishAsync(new FaultingStartSagaEvent(faultId), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await harness.Faulted.AnyAsync<FaultingStartSagaEvent>(cancellationToken: TestContext.CancellationToken));

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<TestSagaDbContext>();
            Assert.AreEqual(0, await db.Set<TestSagaState>().CountAsync(s => s.CorrelationId == faultId, TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(s => s.ProcessedAtUtc != null, TestContext.CancellationToken));
        }

        await harness.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task InboxConsumeFilter_RetriesOnSagaConcurrencyException_AndClearsTrackerAndOutgoingBuffer()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var dbOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .Options;

        await using (var setup = new TestSagaDbContext(dbOptions))
        {
            await setup.Database.EnsureCreatedAsync(TestContext.CancellationToken);
        }

        await using var db = new TestSagaDbContext(dbOptions);
        var outgoingScope = new FakeConsumeOutgoingScope();
        var filter = new InboxConsumeFilter<TestSagaDbContext>(
            db,
            new EfCoreOutboxOptions<TestSagaDbContext>(new EfCoreOutboxOptions()),
            new EfCoreOutboxMessageBuffer<TestSagaDbContext>(db),
            outgoingScope,
            new OutboxDeliverySignal<TestSagaDbContext>(),
            TimeProvider.System,
            NullLogger<InboxConsumeFilter<TestSagaDbContext>>.Instance);

        var consumeContext = new StubConsumeContext<StartSagaEvent>(new StartSagaEvent(Guid.CreateVersion7(), 10m));
        int attempts = 0;

        await filter.InvokeAsync(
            consumeContext,
            async (_, ct) =>
            {
                attempts++;
                outgoingScope.BufferedCount++;
                db.Set<OutboxMessage>().Add(new OutboxMessage
                {
                    MessageId = Guid.CreateVersion7(),
                    OperationKind = OutboxOperationKind.Send,
                    EndpointName = "ep",
                    PrimaryMessageType = "type",
                    MessageTypesJson = "[]",
                    EnvelopeJsonUtf8 = [1, 2, 3],
                    CreatedAtUtc = DateTime.UtcNow,
                });

                if (attempts == 1)
                {
                    throw new SagaConcurrencyException(
                        "Simulated conflict",
                        maxConcurrencyRetries: 2,
                        retryBaseDelay: TimeSpan.Zero,
                        retryMaxDelay: TimeSpan.Zero);
                }

                await Task.CompletedTask;
            },
            TestContext.CancellationToken);

        Assert.AreEqual(2, attempts);
        Assert.AreEqual(1, outgoingScope.ClearCount);
        Assert.AreEqual(1, outgoingScope.BufferedCount);
        Assert.AreEqual(1, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(s => s.ProcessedAtUtc != null, TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task InboxConsumeFilter_WithOuterTransaction_DoesNotRetryOnSagaConcurrencyException()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var dbOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .Options;

        await using (var setup = new TestSagaDbContext(dbOptions))
        {
            await setup.Database.EnsureCreatedAsync(TestContext.CancellationToken);
        }

        await using var db = new TestSagaDbContext(dbOptions);
        await using IDbContextTransaction outerTx = await db.Database.BeginTransactionAsync(TestContext.CancellationToken);

        var outgoingScope = new FakeConsumeOutgoingScope();
        var filter = new InboxConsumeFilter<TestSagaDbContext>(
            db,
            new EfCoreOutboxOptions<TestSagaDbContext>(new EfCoreOutboxOptions()),
            new EfCoreOutboxMessageBuffer<TestSagaDbContext>(db),
            outgoingScope,
            new OutboxDeliverySignal<TestSagaDbContext>(),
            TimeProvider.System,
            NullLogger<InboxConsumeFilter<TestSagaDbContext>>.Instance);

        var consumeContext = new StubConsumeContext<StartSagaEvent>(new StartSagaEvent(Guid.CreateVersion7(), 10m));
        int attempts = 0;

        await Assert.ThrowsExactlyAsync<SagaConcurrencyException>(() =>
            filter.InvokeAsync(
                consumeContext,
                (_, _) =>
                {
                    attempts++;
                    throw new SagaConcurrencyException(
                        "Outer tx conflict",
                        maxConcurrencyRetries: 3,
                        retryBaseDelay: TimeSpan.Zero,
                        retryMaxDelay: TimeSpan.Zero);
                },
                TestContext.CancellationToken));

        Assert.AreEqual(1, attempts);
        Assert.AreEqual(0, outgoingScope.ClearCount);
        await outerTx.RollbackAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task InboxConsumeFilter_WithOuterTransaction_DoesNotInvokeExecutionStrategy()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        DbContextOptions<TestSagaDbContext> setupOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .Options;

        await using (var setup = new TestSagaDbContext(setupOptions))
        {
            await setup.Database.EnsureCreatedAsync(TestContext.CancellationToken);
        }

        var dbOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .ReplaceService<IExecutionStrategyFactory, ThrowingExecutionStrategyFactory>()
            .Options;

        await using var db = new TestSagaDbContext(dbOptions);
        await using IDbContextTransaction outerTx = await db.Database.BeginTransactionAsync(TestContext.CancellationToken);

        var outgoingScope = new FakeConsumeOutgoingScope();
        var filter = new InboxConsumeFilter<TestSagaDbContext>(
            db,
            new EfCoreOutboxOptions<TestSagaDbContext>(new EfCoreOutboxOptions()),
            new EfCoreOutboxMessageBuffer<TestSagaDbContext>(db),
            outgoingScope,
            new OutboxDeliverySignal<TestSagaDbContext>(),
            TimeProvider.System,
            NullLogger<InboxConsumeFilter<TestSagaDbContext>>.Instance);

        var consumeContext = new StubConsumeContext<StartSagaEvent>(new StartSagaEvent(Guid.CreateVersion7(), 10m));
        bool executed = false;

        await filter.InvokeAsync(
            consumeContext,
            (_, _) =>
            {
                executed = true;
                return Task.CompletedTask;
            },
            TestContext.CancellationToken);

        Assert.IsTrue(executed);
        Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(s => s.ProcessedAtUtc != null, TestContext.CancellationToken));
        await outerTx.RollbackAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task EntityFrameworkSagaRepository_PessimisticCorrelateBy_ReverifiesPredicateAfterLock()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        Guid sagaId = Guid.CreateVersion7();

        var baseOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .Options;

        await using (var setup = new TestSagaDbContext(baseOptions))
        {
            await setup.Database.EnsureCreatedAsync(TestContext.CancellationToken);
            setup.Set<TestSagaState>().Add(new TestSagaState
            {
                CorrelationId = sagaId,
                CurrentState = "Active",
                Version = 1,
                ExternalKey = "KEY-A",
            });
            await setup.SaveChangesAsync(TestContext.CancellationToken);
        }

        // After attempt 1's rollback on the shared SQLite connection, durably commit the swapped key
        // so attempt 2's SQL re-query sees KEY-B and returns NotFound.
        var afterRollback = new PostRollbackActionInterceptor(async ct =>
        {
            await using var competing = new TestSagaDbContext(baseOptions);
            TestSagaState row = await competing.Set<TestSagaState>()
                .SingleAsync(s => s.CorrelationId == sagaId, ct);
            row.ExternalKey = "KEY-B";
            row.Version++;
            await competing.SaveChangesAsync(ct);
        });

        var repoDbOptions = new DbContextOptionsBuilder<TestSagaDbContext>()
            .UseSqlite(connection)
            .AddInterceptors(afterRollback)
            .Options;

        var swappingLockStrategy = new KeySwappingLockStrategy(baseOptions, "KEY-B");
        var registration = new SagaLockStrategyRegistration<TestSagaState, TestSagaDbContext>(
            swappingLockStrategy,
            new EfCoreSagaRepositoryOptions
            {
                ConcurrencyMode = SagaConcurrencyMode.Pessimistic,
                MaxConcurrencyRetries = 2,
                RetryBaseDelay = TimeSpan.Zero,
                RetryMaxDelay = TimeSpan.Zero,
            });

        await using ServiceProvider provider = new ServiceCollection().BuildServiceProvider();
        await using var repoDb = new TestSagaDbContext(repoDbOptions);
        var repository = new EntityFrameworkSagaRepository<TestSagaState, TestSagaDbContext>(
            repoDb,
            registration,
            provider,
            TimeProvider.System);

        var plan = new SagaCorrelationPlan<TestSagaState, CompleteByExternalKeyEvent>
        {
            MachineName = "Test",
            EventName = "Complete",
            UsesCorrelationId = false,
            PredicateFactory = ctx =>
            {
                string? value = ctx.Message.ExternalKey;
                return value is null ? null : s => s.ExternalKey == value;
            },
            InMemoryPredicate = (s, ctx) => string.Equals(s.ExternalKey, ctx.Message.ExternalKey, StringComparison.Ordinal),
            InitialStateName = "Initial",
            SetCurrentState = static (s, v) => s.CurrentState = v,
            InsertOnInitial = false,
            CanCreateInstance = false,
        };

        var consumeContext = new StubConsumeContext<CompleteByExternalKeyEvent>(new CompleteByExternalKeyEvent("KEY-A"));

        SagaExecutionResult result = await repository.SendAsync(
            plan,
            consumeContext,
            (_, _) => Task.FromResult(new SagaExecutionResult { Found = true, ShouldPersist = false }),
            TestContext.CancellationToken);

        // First attempt saw KEY-A, lock loaded KEY-B -> threw SagaConcurrencyException -> retry saw no KEY-A match -> NotFound.
        Assert.IsFalse(result.Found);
        Assert.AreEqual(1, swappingLockStrategy.LoadCount);
    }

    [TestMethod]
    public void EntityFrameworkRepository_InvalidOptions_ThrowConfigurationException()
    {
        ServiceBrokerConfigurationException retryEx = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
        {
            var services = new ServiceCollection();
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.AddSagaStateMachine<DeleteOnFinalizeEfStateMachine, TestSagaState>()
                    .EntityFrameworkRepository<TestSagaState, TestSagaDbContext>(repo =>
                    {
                        repo.MaxConcurrencyRetries = -1;
                    });
            });
        });
        StringAssert.Contains(retryEx.Message, nameof(IEfCoreSagaRepositoryConfigurator.MaxConcurrencyRetries));
    }

    private static SqliteConnection CreateOpenSqliteConnection()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    private static async Task EnsureCreatedAsync(IServiceProvider provider, CancellationToken cancellationToken)
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TestSagaDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    private static async Task<bool> WaitForSagaCountAsync<TState>(
        IServiceProvider provider,
        int expectedCount,
        CancellationToken cancellationToken)
        where TState : class, ISagaState
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            await using AsyncServiceScope scope = provider.CreateAsyncScope();
            var query = scope.ServiceProvider.GetRequiredService<ISagaQueryRepository<TState>>();
            IReadOnlyList<TState> items = await query.QueryAsync(cancellationToken: cancellationToken);
            if (items.Count == expectedCount)
            {
                return true;
            }

            await Task.Delay(20, cancellationToken);
        }

        return false;
    }

    private static async Task<bool> WaitForSagaStateAsync<TState>(
        IServiceProvider provider,
        Func<TState, bool> predicate,
        CancellationToken cancellationToken)
        where TState : class, ISagaState
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            await using AsyncServiceScope scope = provider.CreateAsyncScope();
            var query = scope.ServiceProvider.GetRequiredService<ISagaQueryRepository<TState>>();
            IReadOnlyList<TState> items = await query.QueryAsync(cancellationToken: cancellationToken);
            if (items.Any(predicate))
            {
                return true;
            }

            await Task.Delay(20, cancellationToken);
        }

        return false;
    }

    private static async Task<bool> WaitForSagaMissingAsync<TState>(
        IServiceProvider provider,
        Guid correlationId,
        CancellationToken cancellationToken)
        where TState : class, ISagaState
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            await using AsyncServiceScope scope = provider.CreateAsyncScope();
            var query = scope.ServiceProvider.GetRequiredService<ISagaQueryRepository<TState>>();
            TState? item = await query.FindByIdAsync(correlationId, cancellationToken);
            if (item is null)
            {
                return true;
            }

            await Task.Delay(20, cancellationToken);
        }

        return false;
    }

    private sealed record StartSagaEvent(Guid Id, decimal Amount);

    private sealed record FinishSagaEvent(Guid Id);

    private sealed record InstantFinalizeEvent(Guid Id, decimal Amount);

    private sealed record FaultingStartSagaEvent(Guid Id);

    private sealed record BumpAmountEvent(Guid Id, decimal Delta);

    private sealed record StartByExternalKeyEvent(string ExternalKey, decimal Amount);

    private sealed record CompleteByExternalKeyEvent(string? ExternalKey);

    private sealed record DownstreamNotificationEvent(Guid SagaId, decimal Amount);

    private sealed class TestSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }

        public string CurrentState { get; set; } = string.Empty;

        public int Version { get; set; }

        public string? ExternalKey { get; set; }

        public decimal Amount { get; set; }
    }

    private sealed class TestSagaClassMap : SagaClassMap<TestSagaState>
    {
        protected override void ConfigureEntity(EntityTypeBuilder<TestSagaState> builder)
        {
            builder.Property(s => s.ExternalKey).HasMaxLength(128);
        }
    }

    private sealed class TestSagaDbContext(DbContextOptions<TestSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerOutboxInboxEntities(o => o.EnableFilteredIndexes = false);
            modelBuilder.AddServiceBrokerSagaState<TestSagaState>();
        }
    }

    private sealed class CustomSchemaSagaDbContext(DbContextOptions<CustomSchemaSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerSagaState<TestSagaState>(o =>
            {
                o.Schema = "sagas";
                o.TableName = "OrderSagas";
            });
        }
    }

    private sealed class ClassMapSagaDbContext(DbContextOptions<ClassMapSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ApplyConfiguration(new TestSagaClassMap());
        }
    }

    private sealed class PostRollbackActionInterceptor(Func<CancellationToken, Task> onFirstRollback)
        : DbTransactionInterceptor
    {
        private int _invoked;

        public override async Task TransactionRolledBackAsync(
            DbTransaction transaction,
            TransactionEndEventData eventData,
            CancellationToken cancellationToken = default)
        {
            await base.TransactionRolledBackAsync(transaction, eventData, cancellationToken);
            if (Interlocked.Exchange(ref _invoked, 1) == 0)
            {
                await onFirstRollback(cancellationToken);
            }
        }
    }

    private sealed class UnmappedDbContext(DbContextOptions<UnmappedDbContext> options) : DbContext(options);

    private sealed class ThrowingExecutionStrategyFactory(ExecutionStrategyDependencies dependencies) : IExecutionStrategyFactory
    {
        public IExecutionStrategy Create() => new ThrowingExecutionStrategy(dependencies);

        private sealed class ThrowingExecutionStrategy(ExecutionStrategyDependencies dependencies) : IExecutionStrategy
        {
            public bool RetriesOnFailure => true;

            public TResult Execute<TState, TResult>(
                TState state,
                Func<DbContext, TState, TResult> operation,
                Func<DbContext, TState, ExecutionResult<TResult>>? verifySucceeded) =>
                operation(dependencies.CurrentContext.Context, state);

            public Task<TResult> ExecuteAsync<TState, TResult>(
                TState state,
                Func<DbContext, TState, CancellationToken, Task<TResult>> operation,
                Func<DbContext, TState, CancellationToken, Task<ExecutionResult<TResult>>>? verifySucceeded,
                CancellationToken cancellationToken = default)
            {
                // EF Core's own queries/SaveChanges execute inside the strategy even with an open transaction,
                // whereas ExecutionStrategyExtensions.ExecuteAsync(Func<CancellationToken, Task>) passes a delegate as state
                // and fails under retrying strategies when a user transaction is already active.
                if (state is Delegate)
                {
                    throw new InvalidOperationException("Execution strategy must not be invoked when an outer transaction is active.");
                }

                return operation(dependencies.CurrentContext.Context, state, cancellationToken);
            }
        }
    }

    private sealed class ExternalKeySagaStateMachine : ServiceBrokerStateMachine<TestSagaState>
    {
        public SagaState AwaitingCompletion { get; private set; } = null!;

        public SagaState Completed { get; private set; } = null!;

        public SagaEvent<StartByExternalKeyEvent> Started { get; private set; } = null!;

        public SagaEvent<CompleteByExternalKeyEvent> CompletedEvent { get; private set; } = null!;

        public ExternalKeySagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateBy(s => s.ExternalKey, ctx => ctx.Message.ExternalKey));
            Event(() => CompletedEvent, x => x
                .CorrelateBy(s => s.ExternalKey, ctx => ctx.Message.ExternalKey)
                .OnMissingInstance(m => m.Discard()));

            Initially(
                When(Started)
                    .Then(ctx =>
                    {
                        ctx.Saga.ExternalKey = ctx.Message.ExternalKey;
                        ctx.Saga.Amount = ctx.Message.Amount;
                    })
                    .TransitionTo(AwaitingCompletion));

            During(AwaitingCompletion,
                When(CompletedEvent)
                    .TransitionTo(Completed));
        }
    }

    private sealed class DeleteOnFinalizeEfStateMachine : ServiceBrokerStateMachine<TestSagaState>
    {
        public SagaState Active { get; private set; } = null!;

        public SagaEvent<StartSagaEvent> Started { get; private set; } = null!;

        public SagaEvent<FinishSagaEvent> Finished { get; private set; } = null!;

        public SagaEvent<InstantFinalizeEvent> InstantFinalized { get; private set; } = null!;

        public DeleteOnFinalizeEfStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(ctx => ctx.Message.Id));
            Event(() => Finished, x => x.CorrelateById(ctx => ctx.Message.Id));
            Event(() => InstantFinalized, x => x.CorrelateById(ctx => ctx.Message.Id));

            Initially(
                When(Started)
                    .Then(ctx => ctx.Saga.Amount = ctx.Message.Amount)
                    .TransitionTo(Active),
                When(InstantFinalized)
                    .Then(ctx => ctx.Saga.Amount = ctx.Message.Amount)
                    .Finalize());

            During(Active,
                When(Finished)
                    .Finalize());

            SetCompletedWhenFinalized();
        }
    }

    private sealed class AtomicOutboxSagaStateMachine : ServiceBrokerStateMachine<TestSagaState>
    {
        public SagaState Active { get; private set; } = null!;

        public SagaEvent<StartSagaEvent> Started { get; private set; } = null!;

        public SagaEvent<FaultingStartSagaEvent> FaultingStarted { get; private set; } = null!;

        public AtomicOutboxSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(ctx => ctx.Message.Id));
            Event(() => FaultingStarted, x => x.CorrelateById(ctx => ctx.Message.Id));

            Initially(
                When(Started)
                    .Then(ctx => ctx.Saga.Amount = ctx.Message.Amount)
                    .Publish(ctx => new DownstreamNotificationEvent(ctx.Saga.CorrelationId, ctx.Message.Amount))
                    .TransitionTo(Active),
                When(FaultingStarted)
                    .Publish(ctx => new DownstreamNotificationEvent(ctx.Saga.CorrelationId, 0m))
                    .Then(_ => throw new InvalidOperationException("Simulated saga activity failure."))
                    .TransitionTo(Active));
        }
    }

    private sealed class FakeConsumeOutgoingScope : IBrokerConsumeOutgoingScope
    {
        public int BufferedCount { get; set; }

        public int ClearCount { get; private set; }

        public IBrokerOutgoingSink? CurrentSink => null;

        public ConsumeContext? CurrentConsumeContext => null;

        public string? CurrentEndpointName => "test-endpoint";

        public IDisposable PushSink(IBrokerOutgoingSink sink) => NoOpDisposable.Instance;

        public void ClearBufferedOutgoing()
        {
            ClearCount++;
            BufferedCount = 0;
        }

        private sealed class NoOpDisposable : IDisposable
        {
            public static readonly NoOpDisposable Instance = new();

            public void Dispose()
            {
            }
        }
    }

    private sealed class KeySwappingLockStrategy(DbContextOptions<TestSagaDbContext> options, string swappedKey)
        : ISagaLockStrategy
    {
        public int LoadCount { get; private set; }

        public async Task<TState?> LoadForUpdateAsync<TState>(
            DbContext dbContext,
            Guid correlationId,
            CancellationToken cancellationToken = default)
            where TState : class, ISagaState
        {
            LoadCount++;
            await using (var competing = new TestSagaDbContext(options))
            {
                TestSagaState row = await competing.Set<TestSagaState>()
                    .SingleAsync(s => s.CorrelationId == correlationId, cancellationToken);
                row.ExternalKey = swappedKey;
                row.Version++;
                await competing.SaveChangesAsync(cancellationToken);
            }

            return await dbContext.Set<TState>()
                .FirstOrDefaultAsync(s => s.CorrelationId == correlationId, cancellationToken);
        }
    }

    private sealed class SqlCapturingInterceptor(ConcurrentQueue<(string Sql, string[] ParameterValues)> commands)
        : DbCommandInterceptor
    {
        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command,
            CommandEventData eventData,
            InterceptionResult<DbDataReader> result,
            CancellationToken cancellationToken = default)
        {
            string[] values = command.Parameters
                .Cast<DbParameter>()
                .Select(p => Convert.ToString(p.Value, CultureInfo.InvariantCulture) ?? string.Empty)
                .ToArray();
            commands.Enqueue((command.CommandText, values));
            return base.ReaderExecutingAsync(command, eventData, result, cancellationToken);
        }
    }

    private sealed class StubConsumeContext<TMessage>(TMessage message) : ConsumeContext<TMessage>
        where TMessage : class
    {
        public TMessage Message { get; } = message;

        public Guid MessageId { get; } = Guid.CreateVersion7();

        public string MessageType { get; } = typeof(TMessage).FullName ?? typeof(TMessage).Name;

        public IReadOnlyList<string> MessageTypes { get; } = [typeof(TMessage).FullName ?? typeof(TMessage).Name];

        public int SchemaVersion => 1;

        public Guid? CorrelationId => null;

        public Guid? CausationId => null;

        public Guid? ConversationId => null;

        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;

        public DateTimeOffset? ExpiresAt => null;

        public string SourceService => "stub-source";

        public string DestinationService => "stub-destination";

        public string? ResponseService => null;

        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        public CancellationToken CancellationToken => CancellationToken.None;

        public ServiceBrokerReceiveInfo BrokerInfo { get; } = new(
            DeliveryId: Guid.CreateVersion7().ToString("D"),
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: Guid.CreateVersion7(),
            MessageSequenceNumber: 1,
            ServiceName: "stub-service",
            ContractName: "urn:test:contract",
            RetryAttempt: 0,
            RedeliveryAttempt: 0,
            LeaseExpiresAt: DateTimeOffset.UtcNow.AddMinutes(5));

        public Task PublishAsync<T>(T message, CancellationToken cancellationToken = default)
            where T : class =>
            Task.CompletedTask;

        public Task PublishAsync<T>(T message, Action<PublishContext<T>> configure, CancellationToken cancellationToken = default)
            where T : class =>
            Task.CompletedTask;

        public Task PublishBatchAsync<T>(IEnumerable<T> messages, Action<PublishContext<T>>? configureEach = null, CancellationToken cancellationToken = default)
            where T : class =>
            Task.CompletedTask;

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default)
            where TResponse : class =>
            Task.CompletedTask;

        public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default)
            where TResponse : class =>
            Task.CompletedTask;

        public Task<ScheduledMessageHandle> ScheduleSendAsync<T>(
            string endpointName,
            DateTimeOffset scheduledEnqueueTime,
            T message,
            Action<SendContext<T>>? configure = null,
            CancellationToken cancellationToken = default)
            where T : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), scheduledEnqueueTime));

        public Task<ScheduledMessageHandle> ScheduleSendAsync<T>(
            string endpointName,
            TimeSpan delay,
            T message,
            Action<SendContext<T>>? configure = null,
            CancellationToken cancellationToken = default)
            where T : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), DateTimeOffset.UtcNow.Add(delay)));

        public Task<ScheduledMessageHandle> SchedulePublishAsync<T>(
            DateTimeOffset scheduledEnqueueTime,
            T message,
            Action<PublishContext<T>>? configure = null,
            CancellationToken cancellationToken = default)
            where T : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), scheduledEnqueueTime));

        public Task<ScheduledMessageHandle> SchedulePublishAsync<T>(
            TimeSpan delay,
            T message,
            Action<PublishContext<T>>? configure = null,
            CancellationToken cancellationToken = default)
            where T : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), DateTimeOffset.UtcNow.Add(delay)));

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }
}
