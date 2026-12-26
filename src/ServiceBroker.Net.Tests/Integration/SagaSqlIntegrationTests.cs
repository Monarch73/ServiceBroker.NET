using System.Collections.Concurrent;
using System.Data.Common;
using System.Globalization;
using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Diagnostics;
using ServiceBroker.Net.Sagas.Persistence;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.WebUi;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server Testcontainers integration tests for <c>ServiceBroker.Net.Sagas</c> and
/// <see cref="EntityFrameworkSagaRepository{TState, TDbContext}"/> verifying optimistic and pessimistic
/// concurrency, atomic Saga + Outbox + Inbox transactions, retrying execution strategies, real
/// <c>BEGIN CONVERSATION TIMER</c> scheduling across restarts, stale-token discarding, parameterized
/// <c>CorrelateBy</c> SQL translation, finalization deletion, and <c>PartitionKey = CorrelationId</c> FIFO ordering.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class SagaSqlIntegrationTests
{
    private const string OptimisticEndpoint = "saga-sql-opt";
    private const string OptimisticOutEndpoint = "saga-sql-opt-out";
    private const string PessimisticEndpoint = "saga-sql-pess";
    private const string PessimisticOutEndpoint = "saga-sql-pess-out";
    private const string AtomicEndpoint = "saga-sql-atomic";
    private const string AtomicOutEndpoint = "saga-sql-atomic-out";
    private const string AtomicFaultEndpoint = "saga-sql-atomic-fault";
    private const string TimeoutEndpoint = "saga-sql-timeout";
    private const string CorrelateEndpoint = "saga-sql-correlate";
    private const string FinalizeEndpoint = "saga-sql-finalize";
    private const string FifoEndpoint = "saga-sql-fifo";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ConcurrentEvents_OptimisticConcurrency_ZeroLostUpdatesAndZeroDuplicateOutgoing()
    {
        const int eventCount = 12;
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await EnsureCreatedAsync<CounterSagaDbContext>(testDb.ConnectionString, ct);

        await using SagaTestServerHost server = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct);
        var outgoing = new ConcurrentQueue<CounterIncremented>();

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-saga-opt",
            services =>
            {
                services.AddSingleton(outgoing);
                services.AddDbContext<CounterSagaDbContext>(o => o.UseSqlServer(testDb.ConnectionString));
            },
            cfg =>
            {
                cfg.AddSagaStateMachine<CounterSagaStateMachine, CounterSagaState, OptimisticCounterSagaDefinition>()
                    .EntityFrameworkRepository<CounterSagaState, CounterSagaDbContext>(repo =>
                    {
                        repo.ConcurrencyMode = SagaConcurrencyMode.Optimistic;
                        repo.MaxConcurrencyRetries = 15;
                        repo.RetryBaseDelay = TimeSpan.FromMilliseconds(15);
                        repo.RetryMaxDelay = TimeSpan.FromMilliseconds(150);
                    });

                cfg.ReceiveEndpoint(OptimisticOutEndpoint, ep => ep.ConfigureConsumer<CounterIncrementedCaptureConsumer>());
                cfg.ConfigureEndpoints();
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(400), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            Guid sagaId = Guid.CreateVersion7();

            await bus.PublishAsync(new StartCounter(sagaId), cancellationToken: ct);
            await WaitUntilAsync(
                async () => await QueryCounterStateAsync(testDb.ConnectionString, sagaId, ct) is { CurrentState: "Active" },
                TimeSpan.FromSeconds(15),
                "Counter saga initialization (optimistic)",
                ct);

            // Publish competing events without PartitionKey so concurrent consumers contend on SQL Server Version.
            Task[] publishes = Enumerable.Range(1, eventCount)
                .Select(step => bus.PublishAsync(new IncrementCounter(sagaId, step), cancellationToken: ct))
                .ToArray();
            await Task.WhenAll(publishes);

            await WaitUntilAsync(
                async () =>
                {
                    CounterSagaState? state = await QueryCounterStateAsync(testDb.ConnectionString, sagaId, ct);
                    return state is { Count: eventCount } && outgoing.Count >= eventCount;
                },
                TimeSpan.FromSeconds(30),
                "All optimistic increments and outgoing events",
                ct);

            // Confirm no duplicate outgoing notifications appear shortly after completion.
            await Task.Delay(TimeSpan.FromMilliseconds(300), ct);

            CounterSagaState? finalState = await QueryCounterStateAsync(testDb.ConnectionString, sagaId, ct);
            Assert.IsNotNull(finalState);
            Assert.AreEqual(eventCount, finalState.Count);
            Assert.AreEqual(1 + eventCount, finalState.Version);

            CounterIncremented[] delivered = [.. outgoing];
            Assert.HasCount(eventCount, delivered);
            Assert.HasCount(eventCount, delivered.Select(static e => e.StepId).Distinct().ToArray());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ConcurrentEvents_PessimisticConcurrency_UpdlockRowlock_ExactExpectedFinalState()
    {
        const int eventCount = 12;
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await EnsureCreatedAsync<CounterSagaDbContext>(testDb.ConnectionString, ct);

        await using SagaTestServerHost server = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct);
        var outgoing = new ConcurrentQueue<CounterIncremented>();
        var capturedSql = new ConcurrentQueue<(string Sql, string[] ParameterValues)>();
        var sqlInterceptor = new SqlCapturingInterceptor(capturedSql);

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-saga-pess",
            services =>
            {
                services.AddSingleton(outgoing);
                services.AddDbContext<CounterSagaDbContext>(o =>
                    o.UseSqlServer(testDb.ConnectionString).AddInterceptors(sqlInterceptor));
            },
            cfg =>
            {
                cfg.AddSagaStateMachine<CounterSagaStateMachine, CounterSagaState, PessimisticCounterSagaDefinition>()
                    .EntityFrameworkRepository<CounterSagaState, CounterSagaDbContext>(repo =>
                    {
                        repo.ConcurrencyMode = SagaConcurrencyMode.Pessimistic;
                        repo.UseSqlServer();
                        repo.MaxConcurrencyRetries = 10;
                    });

                cfg.ReceiveEndpoint(PessimisticOutEndpoint, ep => ep.ConfigureConsumer<CounterIncrementedCaptureConsumer>());
                cfg.ConfigureEndpoints();
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(400), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            Guid sagaId = Guid.CreateVersion7();

            await bus.PublishAsync(new StartCounter(sagaId), cancellationToken: ct);
            await WaitUntilAsync(
                async () => await QueryCounterStateAsync(testDb.ConnectionString, sagaId, ct) is { CurrentState: "Active" },
                TimeSpan.FromSeconds(15),
                "Counter saga initialization (pessimistic)",
                ct);

            capturedSql.Clear();

            Task[] publishes = Enumerable.Range(1, eventCount)
                .Select(step => bus.PublishAsync(new IncrementCounter(sagaId, step), cancellationToken: ct))
                .ToArray();
            await Task.WhenAll(publishes);

            await WaitUntilAsync(
                async () =>
                {
                    CounterSagaState? state = await QueryCounterStateAsync(testDb.ConnectionString, sagaId, ct);
                    return state is { Count: eventCount } && outgoing.Count >= eventCount;
                },
                TimeSpan.FromSeconds(30),
                "All pessimistic increments and outgoing events",
                ct);

            await Task.Delay(TimeSpan.FromMilliseconds(300), ct);

            bool sawUpdlockHint = capturedSql.Any(cmd =>
                cmd.Sql.Contains("WITH (UPDLOCK, ROWLOCK)", StringComparison.OrdinalIgnoreCase));
            Assert.IsTrue(sawUpdlockHint, "Expected SqlServerSagaLockStrategy to execute WITH (UPDLOCK, ROWLOCK).");

            CounterSagaState? finalState = await QueryCounterStateAsync(testDb.ConnectionString, sagaId, ct);
            Assert.IsNotNull(finalState);
            Assert.AreEqual(eventCount, finalState.Count);
            Assert.AreEqual(1 + eventCount, finalState.Version);

            CounterIncremented[] delivered = [.. outgoing];
            Assert.HasCount(eventCount, delivered);
            Assert.HasCount(eventCount, delivered.Select(static e => e.StepId).Distinct().ToArray());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AtomicSagaOutboxInbox_CommitsAtomicallyAndRollsBackCompletelyOnActivityException()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await EnsureCreatedAsync<AtomicSagaSqlDbContext>(testDb.ConnectionString, ct);

        await using SagaTestServerHost server = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct);
        var acceptedEvents = new ConcurrentQueue<OrderAccepted>();
        var faultedOrders = new ConcurrentQueue<Guid>();

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-saga-atomic",
            services =>
            {
                services.AddSingleton(acceptedEvents);
                services.AddSingleton(faultedOrders);
                services.AddDbContext<AtomicSagaSqlDbContext>(o => o.UseSqlServer(testDb.ConnectionString));
            },
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<AtomicSagaSqlDbContext>(o =>
                {
                    o.UseSqlServer();
                    o.UseBusOutbox();
                    o.DisableDeliveryService = true;
                });
                cfg.UseEntityFrameworkInbox<AtomicSagaSqlDbContext>();
                cfg.AddSagaStateMachine<AtomicOrderSagaStateMachine, AtomicOrderSagaState, AtomicOrderSagaDefinition>()
                    .EntityFrameworkRepository<AtomicOrderSagaState, AtomicSagaSqlDbContext>();

                cfg.ReceiveEndpoint(AtomicOutEndpoint, ep => ep.ConfigureConsumer<OrderAcceptedCaptureConsumer>());
                cfg.ReceiveEndpoint(AtomicFaultEndpoint, ep => ep.ConfigureConsumer<SubmitAtomicOrderFaultConsumer>());
                cfg.ConfigureEndpoints();
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(400), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // 1. Failing activity must roll back Saga + DomainAudit + InboxState + OutboxMessage completely.
            Guid failingOrderId = Guid.CreateVersion7();
            await bus.PublishAsync(new SubmitAtomicOrder(failingOrderId, ShouldThrow: true), cancellationToken: ct);
            await WaitUntilAsync(
                () => Task.FromResult(faultedOrders.Contains(failingOrderId)),
                TimeSpan.FromSeconds(15),
                "Fault<SubmitAtomicOrder> notification for rolled-back order",
                ct);

            await using (var verifyRollbackDb = CreateDbContext<AtomicSagaSqlDbContext>(testDb.ConnectionString))
            {
                Assert.AreEqual(0, await verifyRollbackDb.Set<AtomicOrderSagaState>().CountAsync(ct));
                Assert.AreEqual(0, await verifyRollbackDb.AuditRecords.CountAsync(ct));
                Assert.AreEqual(0, await verifyRollbackDb.Set<InboxState>().CountAsync(s => s.EndpointName == AtomicEndpoint, ct));
                Assert.AreEqual(0, await verifyRollbackDb.Set<OutboxMessage>().CountAsync(ct));
            }

            Assert.IsEmpty(acceptedEvents);

            // 2. Successful activity commits Saga + DomainAudit + InboxState + OutboxMessage in one transaction.
            Guid successOrderId = Guid.CreateVersion7();
            await bus.PublishAsync(new SubmitAtomicOrder(successOrderId, ShouldThrow: false), cancellationToken: ct);
            await WaitUntilAsync(
                async () =>
                {
                    await using var db = CreateDbContext<AtomicSagaSqlDbContext>(testDb.ConnectionString);
                    return await db.Set<AtomicOrderSagaState>().AnyAsync(s => s.CorrelationId == successOrderId, ct);
                },
                TimeSpan.FromSeconds(15),
                "Atomic saga commit for successful order",
                ct);

            await using (var verifyCommitDb = CreateDbContext<AtomicSagaSqlDbContext>(testDb.ConnectionString))
            {
                Assert.AreEqual(1, await verifyCommitDb.Set<AtomicOrderSagaState>().CountAsync(s => s.CorrelationId == successOrderId, ct));
                Assert.AreEqual(1, await verifyCommitDb.AuditRecords.CountAsync(r => r.OrderId == successOrderId, ct));
                Assert.AreEqual(1, await verifyCommitDb.Set<InboxState>().CountAsync(s => s.EndpointName == AtomicEndpoint && s.ProcessedAtUtc != null, ct));
                Assert.AreEqual(1, await verifyCommitDb.Set<OutboxMessage>().CountAsync(ct));
            }

            // Deliver outbox batch and verify downstream receives only the committed event.
            var deliveryService = clientHost.Services.GetRequiredService<OutboxDeliveryService<AtomicSagaSqlDbContext>>();
            int delivered = await deliveryService.DeliverNextBatchAsync(ct);
            Assert.AreEqual(1, delivered);

            await WaitUntilAsync(
                () => Task.FromResult(acceptedEvents.Any(e => e.OrderId == successOrderId)),
                TimeSpan.FromSeconds(15),
                "Outbox-delivered OrderAccepted event",
                ct);

            OrderAccepted[] received = [.. acceptedEvents];
            Assert.HasCount(1, received);
            Assert.AreEqual(successOrderId, received[0].OrderId);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task RetryingExecutionStrategy_EnableRetryOnFailure_SucceedsIncludingOptimisticConflictRetry()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        DbContextOptions<CounterSagaDbContext> baseOptions = new DbContextOptionsBuilder<CounterSagaDbContext>()
            .UseSqlServer(testDb.ConnectionString, static sql =>
                sql.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromSeconds(2), errorNumbersToAdd: null))
            .Options;

        Guid sagaId = Guid.CreateVersion7();
        await using (var setupDb = new CounterSagaDbContext(baseOptions))
        {
            await setupDb.Database.EnsureCreatedAsync(ct);
            setupDb.Set<CounterSagaState>().Add(new CounterSagaState
            {
                CorrelationId = sagaId,
                CurrentState = "Active",
                Version = 1,
                Count = 10,
            });
            await setupDb.SaveChangesAsync(ct);
        }

        // Inject a competing SQL Server commit right before attempt 1 saves so SQL Server raises a real
        // DbUpdateConcurrencyException inside SqlServerRetryingExecutionStrategy.
        var competingWriter = new InjectOnceBeforeSaveInterceptor(async token =>
        {
            await using var competingDb = new CounterSagaDbContext(baseOptions);
            CounterSagaState row = await competingDb.Set<CounterSagaState>().SingleAsync(s => s.CorrelationId == sagaId, token);
            row.Count = 25;
            row.Version++;
            await competingDb.SaveChangesAsync(token);
        });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(TimeProvider.System);
        services.AddDbContext<CounterSagaDbContext>(o =>
            o.UseSqlServer(testDb.ConnectionString, static sql =>
                sql.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromSeconds(2), errorNumbersToAdd: null))
            .AddInterceptors(competingWriter));

        var outgoingScope = new CountingConsumeOutgoingScope();
        services.AddScoped<IBrokerConsumeOutgoingScope>(_ => outgoingScope);
        services.AddSingleton(new SagaLockStrategyRegistration<CounterSagaState, CounterSagaDbContext>(
            new AutoDetectSagaLockStrategy(),
            new EfCoreSagaRepositoryOptions
            {
                ConcurrencyMode = SagaConcurrencyMode.Optimistic,
                MaxConcurrencyRetries = 3,
                RetryBaseDelay = TimeSpan.FromMilliseconds(10),
                RetryMaxDelay = TimeSpan.FromMilliseconds(50),
            }));
        services.AddScoped<EntityFrameworkSagaRepository<CounterSagaState, CounterSagaDbContext>>(sp =>
            new EntityFrameworkSagaRepository<CounterSagaState, CounterSagaDbContext>(
                sp.GetRequiredService<CounterSagaDbContext>(),
                sp.GetRequiredService<SagaLockStrategyRegistration<CounterSagaState, CounterSagaDbContext>>(),
                sp,
                sp.GetService<TimeProvider>(),
                sp.GetService<IBrokerConsumeOutgoingScope>()));

        await using ServiceProvider provider = services.BuildServiceProvider();
        int attempts = 0;

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var repo = scope.ServiceProvider.GetRequiredService<EntityFrameworkSagaRepository<CounterSagaState, CounterSagaDbContext>>();
            var plan = new SagaCorrelationPlan<CounterSagaState, IncrementCounter>
            {
                MachineName = nameof(CounterSagaStateMachine),
                EventName = nameof(IncrementCounter),
                UsesCorrelationId = true,
                CorrelationIdSelector = static ctx => ctx.Message.OrderId,
                InitialStateName = "Initial",
                SetCurrentState = static (s, v) => s.CurrentState = v,
                InsertOnInitial = false,
                CanCreateInstance = false,
            };

            var consumeContext = new StubConsumeContext<IncrementCounter>(new IncrementCounter(sagaId, 1));
            await repo.SendAsync(
                plan,
                consumeContext,
                (instanceCtx, _) =>
                {
                    attempts++;
                    outgoingScope.BufferedCount++;
                    instanceCtx.Instance.Count += 5;
                    return Task.FromResult(new SagaExecutionResult
                    {
                        Found = true,
                        ShouldPersist = true,
                        WasCreated = false,
                        FromState = "Active",
                        ToState = "Active",
                        CorrelationId = sagaId,
                    });
                },
                ct);
        }

        Assert.AreEqual(2, attempts, "Expected attempt 1 conflict retry to succeed on attempt 2.");
        Assert.AreEqual(1, outgoingScope.ClearCount, "Expected buffered outgoing messages from attempt 1 to be cleared.");
        Assert.AreEqual(1, outgoingScope.BufferedCount, "Expected only attempt 2 outgoing messages to remain.");

        await using (var verifyDb = new CounterSagaDbContext(baseOptions))
        {
            CounterSagaState row = await verifyDb.Set<CounterSagaState>().SingleAsync(s => s.CorrelationId == sagaId, ct);
            Assert.AreEqual(30, row.Count, "Expected retry to preserve competing update (25) + 5 = 30.");
            Assert.AreEqual(3, row.Version);
        }

        // Also verify full atomic Saga + Inbox + Outbox path succeeds under SqlServerRetryingExecutionStrategy.
        await using IsolatedTestDatabase atomicDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using var atomicSetup = new AtomicSagaSqlDbContext(
            new DbContextOptionsBuilder<AtomicSagaSqlDbContext>()
                .UseSqlServer(atomicDb.ConnectionString, static sql =>
                    sql.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromSeconds(2), errorNumbersToAdd: null))
                .Options);
        await atomicSetup.Database.EnsureCreatedAsync(ct);

        var atomicServices = new ServiceCollection();
        atomicServices.AddLogging();
        atomicServices.AddSingleton<TimeProvider>(TimeProvider.System);
        atomicServices.AddSingleton<IRawBrokerTransportDispatcher, NoOpRawTransportDispatcher>();
        atomicServices.AddDbContext<AtomicSagaSqlDbContext>(o =>
            o.UseSqlServer(atomicDb.ConnectionString, static sql =>
                sql.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromSeconds(2), errorNumbersToAdd: null)));
        atomicServices.AddServiceBrokerClient(cfg =>
        {
            cfg.AddEntityFrameworkOutbox<AtomicSagaSqlDbContext>(o =>
            {
                o.UseSqlServer();
                o.UseBusOutbox();
                o.DisableDeliveryService = true;
            });
            cfg.AddSagaStateMachine<AtomicOrderSagaStateMachine, AtomicOrderSagaState>()
                .EntityFrameworkRepository<AtomicOrderSagaState, AtomicSagaSqlDbContext>();
        });

        await using ServiceProvider atomicProvider = atomicServices.BuildServiceProvider();
        Guid inboxOrderId = Guid.CreateVersion7();
        Guid inboxMessageId = Guid.CreateVersion7();

        await using (AsyncServiceScope scope = atomicProvider.CreateAsyncScope())
        {
            var filter = scope.ServiceProvider.GetRequiredService<InboxConsumeFilter<AtomicSagaSqlDbContext>>();
            var db = scope.ServiceProvider.GetRequiredService<AtomicSagaSqlDbContext>();
            var repo = scope.ServiceProvider.GetRequiredService<EntityFrameworkSagaRepository<AtomicOrderSagaState, AtomicSagaSqlDbContext>>();
            var outScope = scope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            var stubCtx = new StubConsumeContext<SubmitAtomicOrder>(
                new SubmitAtomicOrder(inboxOrderId, ShouldThrow: false),
                inboxMessageId,
                AtomicEndpoint);

            var plan = new SagaCorrelationPlan<AtomicOrderSagaState, SubmitAtomicOrder>
            {
                MachineName = nameof(AtomicOrderSagaStateMachine),
                EventName = nameof(SubmitAtomicOrder),
                UsesCorrelationId = true,
                CorrelationIdSelector = static ctx => ctx.Message.OrderId,
                InitialStateName = "Initial",
                SetCurrentState = static (s, v) => s.CurrentState = v,
                InsertOnInitial = true,
                CanCreateInstance = true,
            };

            await filter.InvokeAsync(stubCtx, async (_, innerCt) =>
            {
                await repo.SendAsync(
                    plan,
                    stubCtx,
                    async (instanceCtx, stepCt) =>
                    {
                        instanceCtx.Instance.CurrentState = "Accepted";
                        db.AuditRecords.Add(new DomainAuditRecord { OrderId = inboxOrderId, Note = "retry-strategy" });
                        await outScope.CurrentSink!.CaptureAsync(CreatePreparedEnvelope(inboxOrderId), stepCt);
                        return new SagaExecutionResult
                        {
                            Found = true,
                            ShouldPersist = true,
                            WasCreated = instanceCtx.IsNew,
                            FromState = "Initial",
                            ToState = "Accepted",
                            CorrelationId = inboxOrderId,
                        };
                    },
                    innerCt);
            }, ct);
        }

        await using var atomicVerify = CreateDbContext<AtomicSagaSqlDbContext>(atomicDb.ConnectionString);
        Assert.AreEqual(1, await atomicVerify.Set<AtomicOrderSagaState>().CountAsync(s => s.CorrelationId == inboxOrderId, ct));
        Assert.AreEqual(1, await atomicVerify.AuditRecords.CountAsync(r => r.OrderId == inboxOrderId, ct));
        Assert.AreEqual(1, await atomicVerify.Set<InboxState>().CountAsync(s => s.MessageId == inboxMessageId && s.ProcessedAtUtc != null, ct));
        Assert.AreEqual(1, await atomicVerify.Set<OutboxMessage>().CountAsync(ct));
    }

    [TestMethod]
    public async Task RealSqlServerConversationTimer_TimeoutFiresAcrossRestart_UnscheduleAndRescheduleDiscardStaleToken()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await EnsureCreatedAsync<TimeoutSagaDbContext>(testDb.ConnectionString, ct);

        Guid restartSagaId = Guid.CreateVersion7();

        // Phase 1: Start server1 + client1, schedule real SQL Server BEGIN CONVERSATION TIMER timeout, then stop both.
        await using (SagaTestServerHost server1 = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct))
        {
            using IHost client1 = BuildClientHost(
                server1.GrpcAddress,
                "it-saga-timeout-1",
                services => services.AddDbContext<TimeoutSagaDbContext>(o => o.UseSqlServer(testDb.ConnectionString)),
                cfg =>
                {
                    cfg.AddSagaStateMachine<TimeoutSagaStateMachine, TimeoutSagaState, TimeoutSagaDefinition>()
                        .EntityFrameworkRepository<TimeoutSagaState, TimeoutSagaDbContext>();
                    cfg.ConfigureEndpoints();
                });

            await client1.StartAsync(ct);
            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(400), ct);
                IBus bus = client1.Services.GetRequiredService<IBus>();
                await bus.PublishAsync(new StartTimeoutSaga(restartSagaId, DelaySeconds: 4), cancellationToken: ct);

                await WaitUntilAsync(
                    async () =>
                        await QueryTimeoutStateAsync(testDb.ConnectionString, restartSagaId, ct)
                            is { CurrentState: "AwaitingTimeout", TimeoutTokenId: not null }
                        && await CountPendingScheduledMessagesAsync(testDb.ConnectionString, ct) == 1L,
                    TimeSpan.FromSeconds(15),
                    "Timeout saga scheduled state and [sb].[ScheduledMessages] row persisted before restart",
                    ct);
            }
            finally
            {
                await client1.StopAsync(CancellationToken.None);
            }
        }

        // Phase 2: Fresh server2 + client2 pick up the persisted timer, then test Unschedule and stale-token race.
        await using SagaTestServerHost server2 = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct);
        using IHost client2 = BuildClientHost(
            server2.GrpcAddress,
            "it-saga-timeout-2",
            services => services.AddDbContext<TimeoutSagaDbContext>(o => o.UseSqlServer(testDb.ConnectionString)),
            cfg =>
            {
                cfg.AddSagaStateMachine<TimeoutSagaStateMachine, TimeoutSagaState, TimeoutSagaDefinition>()
                    .EntityFrameworkRepository<TimeoutSagaState, TimeoutSagaDbContext>();
                cfg.ConfigureEndpoints();
            });

        await client2.StartAsync(ct);
        try
        {
            await WaitUntilAsync(
                async () => await QueryTimeoutStateAsync(testDb.ConnectionString, restartSagaId, ct) is { CurrentState: "TimedOut" },
                TimeSpan.FromSeconds(25),
                "Scheduled timeout firing across server and client restart",
                ct);

            IBus bus = client2.Services.GetRequiredService<IBus>();

            // Part B: Unschedule cancels timeout so saga stays Cancelled past original delay.
            Guid cancelledSagaId = Guid.CreateVersion7();
            await bus.PublishAsync(new StartTimeoutSaga(cancelledSagaId, DelaySeconds: 3), cancellationToken: ct);
            await WaitUntilAsync(
                async () => await QueryTimeoutStateAsync(testDb.ConnectionString, cancelledSagaId, ct) is { CurrentState: "AwaitingTimeout" },
                TimeSpan.FromSeconds(15),
                "Cancelled timeout saga initialization",
                ct);

            await bus.PublishAsync(new CancelTimeoutSaga(cancelledSagaId), cancellationToken: ct);
            await WaitUntilAsync(
                async () => await QueryTimeoutStateAsync(testDb.ConnectionString, cancelledSagaId, ct) is { CurrentState: "Cancelled", TimeoutTokenId: null },
                TimeSpan.FromSeconds(15),
                "Timeout saga cancellation",
                ct);

            await Task.Delay(TimeSpan.FromSeconds(4), ct);
            TimeoutSagaState? cancelledState = await QueryTimeoutStateAsync(testDb.ConnectionString, cancelledSagaId, ct);
            Assert.IsNotNull(cancelledState);
            Assert.AreEqual("Cancelled", cancelledState.CurrentState);
            Assert.IsNull(cancelledState.TimeoutTokenId);

            // Part C: Reschedule rotates token; late delivery carrying old token header is discarded cleanly.
            Guid rescheduleSagaId = Guid.CreateVersion7();
            await bus.PublishAsync(new StartTimeoutSaga(rescheduleSagaId, DelaySeconds: 30), cancellationToken: ct);
            await WaitUntilAsync(
                async () => await QueryTimeoutStateAsync(testDb.ConnectionString, rescheduleSagaId, ct) is { CurrentState: "AwaitingTimeout", TimeoutTokenId: not null },
                TimeSpan.FromSeconds(15),
                "Reschedule timeout saga initialization",
                ct);

            TimeoutSagaState? initialState = await QueryTimeoutStateAsync(testDb.ConnectionString, rescheduleSagaId, ct);
            Guid oldTokenId = initialState!.TimeoutTokenId!.Value;

            await bus.PublishAsync(new RescheduleTimeoutSaga(rescheduleSagaId, DelaySeconds: 30), cancellationToken: ct);
            await WaitUntilAsync(
                async () =>
                {
                    TimeoutSagaState? state = await QueryTimeoutStateAsync(testDb.ConnectionString, rescheduleSagaId, ct);
                    return state is { CurrentState: "AwaitingTimeout", TimeoutTokenId: not null } && state.TimeoutTokenId != oldTokenId;
                },
                TimeSpan.FromSeconds(15),
                "Timeout saga reschedule token rotation",
                ct);

            TimeoutSagaState? rescheduledState = await QueryTimeoutStateAsync(testDb.ConnectionString, rescheduleSagaId, ct);
            Guid newTokenId = rescheduledState!.TimeoutTokenId!.Value;
            Assert.AreNotEqual(oldTokenId, newTokenId);

            ISendEndpoint timeoutEndpoint = await bus.GetSendEndpointAsync(TimeoutEndpoint, ct);
            await timeoutEndpoint.SendAsync(
                new TimeoutElapsed(rescheduleSagaId),
                ctx => ctx.Headers[SagaHeaders.ScheduleTokenId] = oldTokenId.ToString("D"),
                ct);

            await Task.Delay(TimeSpan.FromMilliseconds(1000), ct);
            TimeoutSagaState? afterStale = await QueryTimeoutStateAsync(testDb.ConnectionString, rescheduleSagaId, ct);
            Assert.IsNotNull(afterStale);
            Assert.AreEqual("AwaitingTimeout", afterStale.CurrentState);
            Assert.AreEqual(newTokenId, afterStale.TimeoutTokenId);
        }
        finally
        {
            await client2.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CorrelateBy_ParameterizedSqlQuery_FindsExactRowAndIgnoresNullSelector()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await EnsureCreatedAsync<ExternalRefSagaDbContext>(testDb.ConnectionString, ct);

        await using SagaTestServerHost server = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct);
        var capturedCommands = new ConcurrentQueue<(string Sql, string[] ParameterValues)>();
        var interceptor = new SqlCapturingInterceptor(capturedCommands);

        Guid nullRefId = Guid.CreateVersion7();
        await using (var seedDb = CreateDbContext<ExternalRefSagaDbContext>(testDb.ConnectionString))
        {
            seedDb.Set<ExternalRefSagaState>().Add(new ExternalRefSagaState
            {
                CorrelationId = nullRefId,
                CurrentState = "AwaitingRef",
                Version = 1,
                ExternalRef = null,
            });
            await seedDb.SaveChangesAsync(ct);
        }

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-saga-correlate",
            services => services.AddDbContext<ExternalRefSagaDbContext>(o =>
                o.UseSqlServer(testDb.ConnectionString).AddInterceptors(interceptor)),
            cfg =>
            {
                cfg.AddSagaStateMachine<ExternalRefSagaStateMachine, ExternalRefSagaState, ExternalRefSagaDefinition>()
                    .EntityFrameworkRepository<ExternalRefSagaState, ExternalRefSagaDbContext>();
                cfg.ConfigureEndpoints();
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(400), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            const string targetRef = "SQL-PARAM-REF-9042";

            await bus.PublishAsync(new StartByExternalRef(targetRef, 123.45m), cancellationToken: ct);
            await WaitUntilAsync(
                async () =>
                {
                    await using var db = CreateDbContext<ExternalRefSagaDbContext>(testDb.ConnectionString);
                    return await db.Set<ExternalRefSagaState>().AnyAsync(s => s.ExternalRef == targetRef, ct);
                },
                TimeSpan.FromSeconds(15),
                "External reference saga creation",
                ct);

            capturedCommands.Clear();

            await bus.PublishAsync(new CompleteByExternalRef(targetRef), cancellationToken: ct);
            await WaitUntilAsync(
                async () =>
                {
                    await using var db = CreateDbContext<ExternalRefSagaDbContext>(testDb.ConnectionString);
                    return await db.Set<ExternalRefSagaState>().AnyAsync(s => s.ExternalRef == targetRef && s.CurrentState == "Completed", ct);
                },
                TimeSpan.FromSeconds(15),
                "External reference saga completion",
                ct);

            bool foundParameterizedLookup = capturedCommands.Any(cmd =>
                cmd.Sql.Contains("ExternalRef", StringComparison.Ordinal)
                && !cmd.Sql.Contains(targetRef, StringComparison.Ordinal)
                && cmd.ParameterValues.Any(v => v == targetRef));
            Assert.IsTrue(foundParameterizedLookup, "Expected CorrelateBy query on SQL Server to use a parameter rather than an inline literal.");

            // Null selector value must be treated as missing rather than matching IS NULL.
            await bus.PublishAsync(new CompleteByExternalRef(null), cancellationToken: ct);
            await Task.Delay(TimeSpan.FromMilliseconds(800), ct);

            await using var verifyDb = CreateDbContext<ExternalRefSagaDbContext>(testDb.ConnectionString);
            ExternalRefSagaState nullRow = await verifyDb.Set<ExternalRefSagaState>().SingleAsync(s => s.CorrelationId == nullRefId, ct);
            Assert.AreEqual("AwaitingRef", nullRow.CurrentState);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task SetCompletedWhenFinalized_DeletesFinalizedRowFromSqlServer()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await EnsureCreatedAsync<FinalizingSagaDbContext>(testDb.ConnectionString, ct);

        await using SagaTestServerHost server = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct);

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-saga-finalize",
            services => services.AddDbContext<FinalizingSagaDbContext>(o => o.UseSqlServer(testDb.ConnectionString)),
            cfg =>
            {
                cfg.AddSagaStateMachine<FinalizingSagaStateMachine, FinalizingSagaState, FinalizingSagaDefinition>()
                    .EntityFrameworkRepository<FinalizingSagaState, FinalizingSagaDbContext>();
                cfg.ConfigureEndpoints();
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(400), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            Guid sagaId = Guid.CreateVersion7();

            await bus.PublishAsync(new StartFinalizingSaga(sagaId), cancellationToken: ct);
            await WaitUntilAsync(
                async () => await CountFinalizingSagaRowsAsync(testDb.ConnectionString, ct) == 1L,
                TimeSpan.FromSeconds(15),
                "Finalizing saga row inserted",
                ct);

            await bus.PublishAsync(new CompleteFinalizingSaga(sagaId), cancellationToken: ct);
            await WaitUntilAsync(
                async () => await CountFinalizingSagaRowsAsync(testDb.ConnectionString, ct) == 0L,
                TimeSpan.FromSeconds(15),
                "Finalized saga row deleted by SetCompletedWhenFinalized",
                ct);

            Assert.AreEqual(0L, await CountFinalizingSagaRowsAsync(testDb.ConnectionString, ct));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PartitionKeyCorrelationId_StrictFifoOrderingAcrossSequentialDependentEvents()
    {
        const int stepCount = 15;
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await EnsureCreatedAsync<FifoSagaDbContext>(testDb.ConnectionString, ct);

        await using SagaTestServerHost server = await SagaTestServerHost.StartAsync(testDb.ConnectionString, ct);

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-saga-fifo",
            services => services.AddDbContext<FifoSagaDbContext>(o => o.UseSqlServer(testDb.ConnectionString)),
            cfg =>
            {
                cfg.AddSagaStateMachine<FifoSagaStateMachine, FifoSagaState, FifoSagaDefinition>()
                    .EntityFrameworkRepository<FifoSagaState, FifoSagaDbContext>();
                cfg.ConfigureEndpoints();
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(400), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            Guid sagaId = Guid.CreateVersion7();
            string partitionKey = sagaId.ToString("D");

            await bus.PublishAsync(
                new StartFifoSaga(sagaId),
                ctx => ctx.PartitionKey = partitionKey,
                ct);

            for (int step = 1; step <= stepCount; step++)
            {
                await bus.PublishAsync(
                    new AppendFifoStep(sagaId, step),
                    ctx => ctx.PartitionKey = partitionKey,
                    ct);
            }

            await WaitUntilAsync(
                async () =>
                {
                    await using var db = CreateDbContext<FifoSagaDbContext>(testDb.ConnectionString);
                    FifoSagaState? state = await db.Set<FifoSagaState>().AsNoTracking().SingleOrDefaultAsync(s => s.CorrelationId == sagaId, ct);
                    return state is { StepCount: stepCount };
                },
                TimeSpan.FromSeconds(25),
                "All FIFO saga steps processed",
                ct);

            await using var verifyDb = CreateDbContext<FifoSagaDbContext>(testDb.ConnectionString);
            FifoSagaState finalState = await verifyDb.Set<FifoSagaState>().AsNoTracking().SingleAsync(s => s.CorrelationId == sagaId, ct);
            string expectedLog = string.Join(',', Enumerable.Range(1, stepCount));
            Assert.AreEqual(expectedLog, finalState.SequenceLog);
            Assert.AreEqual(stepCount, finalState.StepCount);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string applicationName,
        Action<IServiceCollection> configureServices,
        Action<IServiceBrokerClientConfigurator> configureClient)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        configureServices(builder.Services);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = applicationName;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            configureClient(cfg);
        });
        return builder.Build();
    }

    private static TDbContext CreateDbContext<TDbContext>(string connectionString)
        where TDbContext : DbContext
    {
        DbContextOptions<TDbContext> options = new DbContextOptionsBuilder<TDbContext>()
            .UseSqlServer(connectionString)
            .Options;
        return (TDbContext)Activator.CreateInstance(typeof(TDbContext), options)!;
    }

    private static async Task EnsureCreatedAsync<TDbContext>(string connectionString, CancellationToken ct)
        where TDbContext : DbContext
    {
        await using TDbContext db = CreateDbContext<TDbContext>(connectionString);
        await db.Database.EnsureCreatedAsync(ct);
    }

    private static async Task<CounterSagaState?> QueryCounterStateAsync(string connectionString, Guid sagaId, CancellationToken ct)
    {
        await using var db = CreateDbContext<CounterSagaDbContext>(connectionString);
        return await db.Set<CounterSagaState>().AsNoTracking().SingleOrDefaultAsync(s => s.CorrelationId == sagaId, ct);
    }

    private static async Task<TimeoutSagaState?> QueryTimeoutStateAsync(string connectionString, Guid sagaId, CancellationToken ct)
    {
        await using var db = CreateDbContext<TimeoutSagaDbContext>(connectionString);
        return await db.Set<TimeoutSagaState>().AsNoTracking().SingleOrDefaultAsync(s => s.CorrelationId == sagaId, ct);
    }

    private static async Task<long> CountPendingScheduledMessagesAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT COUNT_BIG(*) FROM [sb].[ScheduledMessages] WHERE [Status] = 0;", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountFinalizingSagaRowsAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT COUNT_BIG(*) FROM [FinalizingSagaState];", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await condition())
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct);
        }

        Assert.Fail($"Timed out after {timeout.TotalSeconds:F1}s waiting for: {description}.");
    }

    private static PreparedOutgoingEnvelope CreatePreparedEnvelope(Guid correlationId) => new(
        MessageId: Guid.CreateVersion7(),
        OperationKind: BrokerOutgoingOperationKind.Publish,
        EndpointName: string.Empty,
        PartitionKey: correlationId.ToString("D"),
        PrimaryMessageType: "urn:message:it-saga:order-accepted:v1",
        MessageTypes: ["urn:message:it-saga:order-accepted:v1"],
        EnvelopeJsonUtf8: System.Text.Encoding.UTF8.GetBytes("{}"),
        CreatedAtUtc: DateTimeOffset.UtcNow);

    private sealed class SagaTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private SagaTestServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }

        public static async Task<SagaTestServerHost> StartAsync(string sqlConnectionString, CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                },
                static _ => { });
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            app.MapServiceBrokerManagementApi();
            app.MapServiceBrokerWebUi();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            return new SagaTestServerHost(app, new Uri(addresses[1]));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    // --- Shared message contracts ---

    [MessageType("urn:message:it-saga:start-counter:v1")]
    private sealed record StartCounter(Guid OrderId);

    [MessageType("urn:message:it-saga:increment-counter:v1")]
    private sealed record IncrementCounter(Guid OrderId, int StepId);

    [MessageType("urn:message:it-saga:counter-incremented:v1")]
    private sealed record CounterIncremented(Guid OrderId, int StepId);

    [MessageType("urn:message:it-saga:submit-atomic:v1")]
    private sealed record SubmitAtomicOrder(Guid OrderId, bool ShouldThrow);

    [MessageType("urn:message:it-saga:order-accepted:v1")]
    private sealed record OrderAccepted(Guid OrderId);

    [MessageType("urn:message:it-saga:start-timeout:v1")]
    private sealed record StartTimeoutSaga(Guid SagaId, int DelaySeconds);

    [MessageType("urn:message:it-saga:cancel-timeout:v1")]
    private sealed record CancelTimeoutSaga(Guid SagaId);

    [MessageType("urn:message:it-saga:reschedule-timeout:v1")]
    private sealed record RescheduleTimeoutSaga(Guid SagaId, int DelaySeconds);

    [MessageType("urn:message:it-saga:timeout-elapsed:v1")]
    private sealed record TimeoutElapsed(Guid SagaId);

    [MessageType("urn:message:it-saga:start-ref:v1")]
    private sealed record StartByExternalRef(string ExternalRef, decimal Amount);

    [MessageType("urn:message:it-saga:complete-ref:v1")]
    private sealed record CompleteByExternalRef(string? ExternalRef);

    [MessageType("urn:message:it-saga:start-finalizing:v1")]
    private sealed record StartFinalizingSaga(Guid SagaId);

    [MessageType("urn:message:it-saga:complete-finalizing:v1")]
    private sealed record CompleteFinalizingSaga(Guid SagaId);

    [MessageType("urn:message:it-saga:start-fifo:v1")]
    private sealed record StartFifoSaga(Guid SagaId);

    [MessageType("urn:message:it-saga:append-fifo:v1")]
    private sealed record AppendFifoStep(Guid SagaId, int Step);

    // --- Scenarios 1, 2 & 4: Counter Saga (Optimistic / Pessimistic / RetryingStrategy) ---

    private sealed class CounterSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public int Count { get; set; }
    }

    private sealed class CounterSagaDbContext(DbContextOptions<CounterSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerSagaState<CounterSagaState>();
        }
    }

    private sealed class CounterSagaStateMachine : ServiceBrokerStateMachine<CounterSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartCounter> Started { get; private set; } = null!;
        public SagaEvent<IncrementCounter> Incremented { get; private set; } = null!;

        public CounterSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => Incremented, x => x.CorrelateById(c => c.Message.OrderId));

            Initially(
                When(Started)
                    .TransitionTo(Active));

            During(Active,
                When(Incremented)
                    .Then(ctx => ctx.Saga.Count++)
                    .Publish(ctx => new CounterIncremented(ctx.Saga.CorrelationId, ctx.Message.StepId)));
        }
    }

    private sealed class OptimisticCounterSagaDefinition : SagaDefinition<CounterSagaState>
    {
        public OptimisticCounterSagaDefinition()
        {
            EndpointName = OptimisticEndpoint;
            ConcurrentMessageLimit = 12;
        }
    }

    private sealed class PessimisticCounterSagaDefinition : SagaDefinition<CounterSagaState>
    {
        public PessimisticCounterSagaDefinition()
        {
            EndpointName = PessimisticEndpoint;
            ConcurrentMessageLimit = 12;
        }
    }

    private sealed class CounterIncrementedCaptureConsumer(ConcurrentQueue<CounterIncremented> captured) : IConsumer<CounterIncremented>
    {
        public Task ConsumeAsync(ConsumeContext<CounterIncremented> context, CancellationToken cancellationToken = default)
        {
            captured.Enqueue(context.Message);
            return Task.CompletedTask;
        }
    }

    // --- Scenario 3: Atomic Saga + Outbox + Inbox ---

    private sealed class AtomicOrderSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
    }

    private sealed class DomainAuditRecord
    {
        public int Id { get; set; }
        public Guid OrderId { get; set; }
        public string Note { get; set; } = string.Empty;
    }

    private sealed class AtomicSagaSqlDbContext(DbContextOptions<AtomicSagaSqlDbContext> options) : DbContext(options)
    {
        public DbSet<DomainAuditRecord> AuditRecords => Set<DomainAuditRecord>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerOutboxInboxEntities();
            modelBuilder.AddServiceBrokerSagaState<AtomicOrderSagaState>();
            modelBuilder.Entity<DomainAuditRecord>(entity =>
            {
                entity.HasKey(static e => e.Id);
                entity.Property(static e => e.Note).HasMaxLength(128).IsRequired();
            });
        }
    }

    private sealed class AtomicOrderSagaStateMachine : ServiceBrokerStateMachine<AtomicOrderSagaState>
    {
        public SagaState Accepted { get; private set; } = null!;
        public SagaEvent<SubmitAtomicOrder> Submitted { get; private set; } = null!;

        public AtomicOrderSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Submitted, x => x.CorrelateById(c => c.Message.OrderId));

            Initially(
                When(Submitted)
                    .ThenAsync(async ctx =>
                    {
                        var db = ctx.Services.GetRequiredService<AtomicSagaSqlDbContext>();
                        db.AuditRecords.Add(new DomainAuditRecord
                        {
                            OrderId = ctx.Saga.CorrelationId,
                            Note = ctx.Message.ShouldThrow ? "will-rollback" : "committed",
                        });
                        await db.SaveChangesAsync(ctx.CancellationToken);
                    })
                    .Publish(ctx => new OrderAccepted(ctx.Saga.CorrelationId))
                    .TransitionTo(Accepted)
                    .If(ctx => ctx.Message.ShouldThrow, static b =>
                        b.Then(_ => throw new InvalidOperationException("Simulated saga activity failure for atomic rollback test."))));
        }
    }

    private sealed class AtomicOrderSagaDefinition : SagaDefinition<AtomicOrderSagaState>
    {
        public AtomicOrderSagaDefinition()
        {
            EndpointName = AtomicEndpoint;
            ConcurrentMessageLimit = 1;
            PublishFaults = true;
        }

        protected override void ConfigureSaga(IReceiveEndpointConfigurator endpointConfigurator)
        {
            endpointConfigurator.UseImmediateRetry(static r => r.None());
        }
    }

    private sealed class OrderAcceptedCaptureConsumer(ConcurrentQueue<OrderAccepted> captured) : IConsumer<OrderAccepted>
    {
        public Task ConsumeAsync(ConsumeContext<OrderAccepted> context, CancellationToken cancellationToken = default)
        {
            captured.Enqueue(context.Message);
            return Task.CompletedTask;
        }
    }

    private sealed class SubmitAtomicOrderFaultConsumer(ConcurrentQueue<Guid> faulted) : IConsumer<Fault<SubmitAtomicOrder>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<SubmitAtomicOrder>> context, CancellationToken cancellationToken = default)
        {
            faulted.Enqueue(context.Message.Message.OrderId);
            return Task.CompletedTask;
        }
    }

    // --- Scenario 5: Real SQL Server Conversation Timer Scheduling ---

    private sealed class TimeoutSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public Guid? TimeoutTokenId { get; set; }
    }

    private sealed class TimeoutSagaDbContext(DbContextOptions<TimeoutSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerSagaState<TimeoutSagaState>();
        }
    }

    private sealed class TimeoutSagaStateMachine : ServiceBrokerStateMachine<TimeoutSagaState>
    {
        public SagaState AwaitingTimeout { get; private set; } = null!;
        public SagaState TimedOut { get; private set; } = null!;
        public SagaState Cancelled { get; private set; } = null!;

        public SagaEvent<StartTimeoutSaga> Started { get; private set; } = null!;
        public SagaEvent<CancelTimeoutSaga> CancelRequested { get; private set; } = null!;
        public SagaEvent<RescheduleTimeoutSaga> RescheduleRequested { get; private set; } = null!;
        public SagaSchedule<TimeoutSagaState, TimeoutElapsed> Expiration { get; private set; } = null!;

        public TimeoutSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.SagaId));
            Event(() => CancelRequested, x => x.CorrelateById(c => c.Message.SagaId));
            Event(() => RescheduleRequested, x => x.CorrelateById(c => c.Message.SagaId));
            Schedule(() => Expiration, x => x.TimeoutTokenId, s =>
            {
                s.Delay = TimeSpan.FromSeconds(5);
                s.Received(r => r.CorrelateById(c => c.Message.SagaId));
            });

            Initially(
                When(Started)
                    .Schedule(
                        Expiration,
                        ctx => new TimeoutElapsed(ctx.Saga.CorrelationId),
                        ctx => TimeSpan.FromSeconds(ctx.Message.DelaySeconds))
                    .TransitionTo(AwaitingTimeout));

            During(AwaitingTimeout,
                When(CancelRequested)
                    .Unschedule(Expiration)
                    .TransitionTo(Cancelled),
                When(RescheduleRequested)
                    .Schedule(
                        Expiration,
                        ctx => new TimeoutElapsed(ctx.Saga.CorrelationId),
                        ctx => TimeSpan.FromSeconds(ctx.Message.DelaySeconds)),
                When(Expiration.Received)
                    .TransitionTo(TimedOut));
        }
    }

    private sealed class TimeoutSagaDefinition : SagaDefinition<TimeoutSagaState>
    {
        public TimeoutSagaDefinition()
        {
            EndpointName = TimeoutEndpoint;
            ConcurrentMessageLimit = 1;
        }
    }

    // --- Scenario 6: CorrelateBy parameterized SQL ---

    private sealed class ExternalRefSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public string? ExternalRef { get; set; }
        public decimal Amount { get; set; }
    }

    private sealed class ExternalRefSagaDbContext(DbContextOptions<ExternalRefSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerSagaState<ExternalRefSagaState>();
            modelBuilder.Entity<ExternalRefSagaState>(entity =>
            {
                entity.Property(static e => e.ExternalRef).HasMaxLength(128);
                entity.Property(static e => e.Amount).HasPrecision(18, 2);
            });
        }
    }

    private sealed class ExternalRefSagaStateMachine : ServiceBrokerStateMachine<ExternalRefSagaState>
    {
        public SagaState AwaitingRef { get; private set; } = null!;
        public SagaState Completed { get; private set; } = null!;
        public SagaEvent<StartByExternalRef> Started { get; private set; } = null!;
        public SagaEvent<CompleteByExternalRef> CompletedEvent { get; private set; } = null!;

        public ExternalRefSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x
                .CorrelateBy(s => s.ExternalRef, ctx => ctx.Message.ExternalRef)
                .SelectId(_ => Guid.CreateVersion7()));
            Event(() => CompletedEvent, x => x
                .CorrelateBy(s => s.ExternalRef, ctx => ctx.Message.ExternalRef)
                .OnMissingInstance(m => m.Discard()));

            Initially(
                When(Started)
                    .Then(ctx =>
                    {
                        ctx.Saga.ExternalRef = ctx.Message.ExternalRef;
                        ctx.Saga.Amount = ctx.Message.Amount;
                    })
                    .TransitionTo(AwaitingRef));

            During(AwaitingRef,
                When(CompletedEvent)
                    .TransitionTo(Completed));
        }
    }

    private sealed class ExternalRefSagaDefinition : SagaDefinition<ExternalRefSagaState>
    {
        public ExternalRefSagaDefinition()
        {
            EndpointName = CorrelateEndpoint;
            ConcurrentMessageLimit = 1;
        }
    }

    // --- Scenario 7: SetCompletedWhenFinalized deletion ---

    private sealed class FinalizingSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
    }

    private sealed class FinalizingSagaDbContext(DbContextOptions<FinalizingSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerSagaState<FinalizingSagaState>();
        }
    }

    private sealed class FinalizingSagaStateMachine : ServiceBrokerStateMachine<FinalizingSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartFinalizingSaga> Started { get; private set; } = null!;
        public SagaEvent<CompleteFinalizingSaga> Completed { get; private set; } = null!;

        public FinalizingSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.SagaId));
            Event(() => Completed, x => x.CorrelateById(c => c.Message.SagaId));

            Initially(
                When(Started)
                    .TransitionTo(Active));

            During(Active,
                When(Completed)
                    .Finalize());

            SetCompletedWhenFinalized();
        }
    }

    private sealed class FinalizingSagaDefinition : SagaDefinition<FinalizingSagaState>
    {
        public FinalizingSagaDefinition()
        {
            EndpointName = FinalizeEndpoint;
            ConcurrentMessageLimit = 1;
        }
    }

    // --- Scenario 8: PartitionKey = CorrelationId FIFO ordering ---

    private sealed class FifoSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public int StepCount { get; set; }
        public string SequenceLog { get; set; } = string.Empty;
    }

    private sealed class FifoSagaDbContext(DbContextOptions<FifoSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerSagaState<FifoSagaState>();
            modelBuilder.Entity<FifoSagaState>(entity =>
            {
                entity.Property(static e => e.SequenceLog).HasMaxLength(512).IsRequired();
            });
        }
    }

    private sealed class FifoSagaStateMachine : ServiceBrokerStateMachine<FifoSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartFifoSaga> Started { get; private set; } = null!;
        public SagaEvent<AppendFifoStep> StepAppended { get; private set; } = null!;

        public FifoSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.SagaId));
            Event(() => StepAppended, x => x.CorrelateById(c => c.Message.SagaId));

            Initially(
                When(Started)
                    .TransitionTo(Active));

            During(Active,
                When(StepAppended)
                    .Then(ctx =>
                    {
                        ctx.Saga.StepCount++;
                        ctx.Saga.SequenceLog = ctx.Saga.SequenceLog.Length == 0
                            ? ctx.Message.Step.ToString(CultureInfo.InvariantCulture)
                            : $"{ctx.Saga.SequenceLog},{ctx.Message.Step.ToString(CultureInfo.InvariantCulture)}";
                    }));
        }
    }

    private sealed class FifoSagaDefinition : SagaDefinition<FifoSagaState>
    {
        public FifoSagaDefinition()
        {
            EndpointName = FifoEndpoint;
            ConcurrentMessageLimit = 8;
        }
    }

    // --- Test infrastructure helpers ---

    private sealed class SqlCapturingInterceptor(ConcurrentQueue<(string Sql, string[] ParameterValues)> captured) : DbCommandInterceptor
    {
        public override InterceptionResult<DbDataReader> ReaderExecuting(
            DbCommand command,
            CommandEventData eventData,
            InterceptionResult<DbDataReader> result)
        {
            Capture(command);
            return base.ReaderExecuting(command, eventData, result);
        }

        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(
            DbCommand command,
            CommandEventData eventData,
            InterceptionResult<DbDataReader> result,
            CancellationToken cancellationToken = default)
        {
            Capture(command);
            return base.ReaderExecutingAsync(command, eventData, result, cancellationToken);
        }

        private void Capture(DbCommand command)
        {
            string[] values = command.Parameters
                .Cast<DbParameter>()
                .Select(static p => Convert.ToString(p.Value, CultureInfo.InvariantCulture) ?? string.Empty)
                .ToArray();
            captured.Enqueue((command.CommandText, values));
        }
    }

    private sealed class InjectOnceBeforeSaveInterceptor(Func<CancellationToken, Task> onFirstSaveAsync) : SaveChangesInterceptor
    {
        private int _triggered;

        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.Exchange(ref _triggered, 1) == 0)
            {
                await onFirstSaveAsync(cancellationToken);
            }

            return await base.SavingChangesAsync(eventData, result, cancellationToken);
        }
    }

    private sealed class CountingConsumeOutgoingScope : IBrokerConsumeOutgoingScope
    {
        public int BufferedCount { get; set; }

        public int ClearCount { get; private set; }

        public IBrokerOutgoingSink? CurrentSink => null;

        public ConsumeContext? CurrentConsumeContext => null;

        public string? CurrentEndpointName => AtomicEndpoint;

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

    private sealed class NoOpRawTransportDispatcher : IRawBrokerTransportDispatcher
    {
        public int MaxBatchPayloadBytes => 1024 * 1024;

        public Task SendRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task PublishRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task ScheduleRawAsync(PreparedOutgoingEnvelope message, CancellationToken cancellationToken = default)
            => Task.CompletedTask;
    }

    private sealed class StubConsumeContext<TMessage>(
        TMessage message,
        Guid? messageId = null,
        string endpointName = "stub-saga-ep") : ConsumeContext<TMessage>
        where TMessage : class
    {
        public TMessage Message { get; } = message;

        public Guid MessageId { get; } = messageId ?? Guid.CreateVersion7();

        public string MessageType { get; } = typeof(TMessage).FullName ?? typeof(TMessage).Name;

        public IReadOnlyList<string> MessageTypes { get; } = [typeof(TMessage).FullName ?? typeof(TMessage).Name];

        public int SchemaVersion => 1;

        public Guid? CorrelationId => null;

        public Guid? CausationId => null;

        public Guid? ConversationId => null;

        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;

        public DateTimeOffset? ExpiresAt => null;

        public string SourceService => "stub-source";

        public string DestinationService { get; } = endpointName;

        public string? ResponseService => null;

        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        public CancellationToken CancellationToken => CancellationToken.None;

        public ServiceBrokerReceiveInfo BrokerInfo { get; } = new(
            DeliveryId: Guid.CreateVersion7().ToString("D"),
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: Guid.CreateVersion7(),
            MessageSequenceNumber: 1,
            ServiceName: endpointName,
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
