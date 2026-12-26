using System.Data.Common;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Diagnostics;
using ServiceBroker.Net.Sagas.Persistence;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit.Sagas;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SagaTestHarnessTests
{
    private static readonly TimeSpan PaymentTimeoutDelay = TimeSpan.FromMinutes(15);
    private static readonly TimeSpan ExtendedTimeoutDelay = TimeSpan.FromMinutes(45);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task OrderWorkflow_PaymentBeforeTimeout_UnschedulesFinalizesAndDeletes_InMemory()
    {
        await RunOrderPaymentBeforeTimeoutWorkflowAsync(useEntityFramework: false);
    }

    [TestMethod]
    public async Task OrderWorkflow_PaymentBeforeTimeout_UnschedulesFinalizesAndDeletes_SqliteEfCore()
    {
        await RunOrderPaymentBeforeTimeoutWorkflowAsync(useEntityFramework: true);
    }

    [TestMethod]
    public async Task OrderWorkflow_AdvancingManualTimeProvider_FiresTimeoutAndTransitionsToCancelled_InMemory()
    {
        await RunOrderTimeoutWorkflowAsync(useEntityFramework: false);
    }

    [TestMethod]
    public async Task OrderWorkflow_AdvancingManualTimeProvider_FiresTimeoutAndTransitionsToCancelled_SqliteEfCore()
    {
        await RunOrderTimeoutWorkflowAsync(useEntityFramework: true);
    }

    [TestMethod]
    public async Task SqliteEfCore_ProbesWhileConsumerHoldsPendingTransaction_DoNotThrowAndObserveStateAfterCommit()
    {
        var clock = new ManualTimeProvider();
        var interceptor = new TransactionHoldingInterceptor();
        await using SqliteConnection connection = CreateOpenSqliteConnection();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<HarnessSagaDbContext>(o => o.UseSqlite(connection).AddInterceptors(interceptor));
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddSagaStateMachine<OrderSagaStateMachine, OrderSagaState, OrderSagaDefinition>()
                .EntityFrameworkRepository<OrderSagaState, HarnessSagaDbContext>();
            cfg.ConfigureEndpoints();
        }, harnessOptions =>
        {
            harnessOptions.TimeProvider = clock;
            harnessOptions.TestTimeout = TimeSpan.FromSeconds(5);
            harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(50);
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        try
        {
            ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
                harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

            Guid orderId = Guid.CreateVersion7();

            // Phase 1: untracked/new saga while initial consumer holds an open SQLite transaction.
            interceptor.ArmNextTransaction();
            try
            {
                await harness.Bus.PublishAsync(
                    new OrderSubmitted(orderId, 42m),
                    cancellationToken: TestContext.CancellationToken);

                await interceptor.WaitForTransactionStartedAsync(TestContext.CancellationToken);

                Task<bool> initialWait = sagaHarness.ContainsInStateAsync(
                    orderId,
                    sagaHarness.StateMachine.AwaitingPayment,
                    TestContext.CancellationToken);

                await Task.Delay(50, TestContext.CancellationToken);
                Assert.IsFalse(initialWait.IsFaulted, initialWait.Exception?.ToString());

                interceptor.Release();
                Assert.IsTrue(await initialWait);
            }
            finally
            {
                interceptor.Release();
            }

            Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<OrderSubmitted>(
                msg => msg.OrderId == orderId,
                TestContext.CancellationToken));

            // Phase 2: already-tracked saga transitioning on timeout while consumer holds an open SQLite transaction.
            interceptor.ArmNextTransaction();
            try
            {
                clock.Advance(PaymentTimeoutDelay);

                await interceptor.WaitForTransactionStartedAsync(TestContext.CancellationToken);

                Task<bool> cancelWait = sagaHarness.ContainsInStateAsync(
                    orderId,
                    sagaHarness.StateMachine.Cancelled,
                    TestContext.CancellationToken);

                await Task.Delay(50, TestContext.CancellationToken);
                Assert.IsFalse(cancelWait.IsFaulted, cancelWait.Exception?.ToString());

                interceptor.Release();
                Assert.IsTrue(await cancelWait);
            }
            finally
            {
                interceptor.Release();
            }

            Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<PaymentExpired>(
                msg => msg.OrderId == orderId,
                TestContext.CancellationToken));

            await using AsyncServiceScope scope = provider.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<HarnessSagaDbContext>();
            OrderSagaState persisted = await db.Set<OrderSagaState>()
                .SingleAsync(s => s.CorrelationId == orderId, TestContext.CancellationToken);
            Assert.AreEqual(sagaHarness.StateMachine.Cancelled.Name, persisted.CurrentState);
        }
        finally
        {
            interceptor.Release();
            await harness.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task OrderWorkflow_RescheduleAndStaleToken_IgnoresOldTimeoutAndHonorsNewDeadline()
    {
        var clock = new ManualTimeProvider();
        await using HarnessHost host = await CreateHostAsync<OrderSagaStateMachine, OrderSagaState>(
            clock,
            useEntityFramework: false);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            host.Harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await host.Harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 120m),
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));
        ScheduledMessageRecord? firstSchedule = await host.Harness.Scheduled.FirstOrDefaultAsync(
            record => record.Message is PaymentExpired expired && expired.OrderId == orderId,
            TestContext.CancellationToken);
        Assert.IsNotNull(firstSchedule);
        Assert.AreEqual(1, host.Harness.GetPendingScheduledMessageCount());

        // Reschedule timeout to +45m from now.
        await host.Harness.Bus.PublishAsync(
            new ReschedulePaymentTimeout(orderId, ExtendedTimeoutDelay),
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<ReschedulePaymentTimeout>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));

        ScheduledMessageRecord? secondSchedule = await host.Harness.Scheduled.FirstOrDefaultAsync(
            record => record.Message is PaymentExpired expired
                && expired.OrderId == orderId
                && record.TokenId != firstSchedule.TokenId,
            TestContext.CancellationToken);
        Assert.IsNotNull(secondSchedule);
        Assert.AreEqual(1, host.Harness.GetPendingScheduledMessageCount());

        // Advance past the original 15m deadline; the old schedule was cancelled and must not fire.
        clock.Advance(PaymentTimeoutDelay + TimeSpan.FromMinutes(1));
        Assert.IsTrue(sagaHarness.ContainsInState(orderId, sagaHarness.StateMachine.AwaitingPayment));

        // Simulate a late broker race where the obsolete schedule token arrives anyway.
        ISendEndpoint sendEndpoint = await host.Harness.Bus.GetSendEndpointAsync(
            OrderSagaDefinition.Name,
            TestContext.CancellationToken);
        await sendEndpoint.SendAsync(
            new PaymentExpired(orderId),
            configure: ctx => ctx.Headers[SagaHeaders.ScheduleTokenId] = firstSchedule.TokenId.ToString("D"),
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<PaymentExpired>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));
        Assert.IsTrue(sagaHarness.ContainsInState(orderId, sagaHarness.StateMachine.AwaitingPayment));
        Assert.AreEqual(1, host.Harness.GetPendingScheduledMessageCount());

        // Advance past the rescheduled 45m deadline; the active token fires and cancels the order.
        clock.Advance(ExtendedTimeoutDelay);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.Cancelled, TestContext.CancellationToken));
        Assert.AreEqual(0, host.Harness.GetPendingScheduledMessageCount());
    }

    [TestMethod]
    public async Task CompositeEvent_ForkJoin_TransitionsOnceWhenAllConstituentsArrive()
    {
        var clock = new ManualTimeProvider();
        await using HarnessHost host = await CreateHostAsync<OrderSagaStateMachine, OrderSagaState>(
            clock,
            useEntityFramework: false);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            host.Harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await host.Harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 80m),
            cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));

        // Send duplicate InventoryReserved first; saga must NOT advance to ReadyToShip yet.
        await host.Harness.Bus.PublishAsync(new InventoryReserved(orderId), cancellationToken: TestContext.CancellationToken);
        await host.Harness.Bus.PublishAsync(new InventoryReserved(orderId), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<InventoryReserved>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));
        Assert.IsTrue(sagaHarness.ContainsInState(orderId, sagaHarness.StateMachine.AwaitingPayment));

        // Second constituent completes the fork-join and transitions to ReadyToShip exactly once.
        await host.Harness.Bus.PublishAsync(new FraudCheckPassed(orderId), cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.ReadyToShip, TestContext.CancellationToken));

        IReadOnlyList<OrderSagaState> readyMatches = await sagaHarness.Sagas.SelectAsync(
            s => s.CorrelationId == orderId && s.CurrentState == sagaHarness.StateMachine.ReadyToShip.Name,
            TestContext.CancellationToken);
        Assert.AreEqual(1, readyMatches.Count);
        Assert.AreEqual(1, readyMatches[0].ReadyTransitions);
    }

    [TestMethod]
    public async Task InboundRespond_AndMissingInstanceRespond_WorkViaCreateRequestClient()
    {
        var clock = new ManualTimeProvider();
        await using HarnessHost host = await CreateHostAsync<OrderSagaStateMachine, OrderSagaState>(
            clock,
            useEntityFramework: false);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            host.Harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        IRequestClient<GetOrderStatus> client = host.Harness.CreateRequestClient<GetOrderStatus>(
            destinationEndpoint: OrderSagaDefinition.Name,
            timeout: TimeSpan.FromSeconds(5));

        Guid missingId = Guid.CreateVersion7();
        Response<OrderStatusResponse> missingReply = await client.GetResponseAsync<OrderStatusResponse>(
            new GetOrderStatus(missingId),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(missingId, missingReply.Message.OrderId);
        Assert.IsFalse(missingReply.Message.Found);
        Assert.AreEqual("NotFound", missingReply.Message.Status);

        Guid existingId = Guid.CreateVersion7();
        await host.Harness.Bus.PublishAsync(
            new OrderSubmitted(existingId, 250m),
            cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(existingId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));

        Response<OrderStatusResponse> existingReply = await client.GetResponseAsync<OrderStatusResponse>(
            new GetOrderStatus(existingId),
            cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(existingId, existingReply.Message.OrderId);
        Assert.IsTrue(existingReply.Message.Found);
        Assert.AreEqual(sagaHarness.StateMachine.AwaitingPayment.Name, existingReply.Message.Status);
        Assert.AreEqual(250m, existingReply.Message.TotalAmount);
    }

    [TestMethod]
    public async Task PublishFaults_EmitsFaultEventWhenSagaActivityThrowsTerminally()
    {
        var clock = new ManualTimeProvider();
        await using HarnessHost host = await CreateHostAsync<OrderSagaStateMachine, OrderSagaState>(
            clock,
            useEntityFramework: false);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            host.Harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await host.Harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 10m),
            cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));

        await host.Harness.Bus.PublishAsync(
            new FailOrderProcessing(orderId, "boom"),
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.Faulted.AnyAsync<FailOrderProcessing>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));

        Assert.IsTrue(await host.Harness.Published.AnyAsync<Fault<FailOrderProcessing>>(
            fault => fault.Message.OrderId == orderId,
            TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ResiliencePolicies_CircuitBreakerOpensOnSagaEndpointAfterRepeatedFailures()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddSagaStateMachine<OrderSagaStateMachine, OrderSagaState, CircuitBreakerOrderSagaDefinition>()
                .InMemoryRepository();
            cfg.ConfigureEndpoints();
        }, harnessOptions =>
        {
            harnessOptions.TestTimeout = TimeSpan.FromSeconds(5);
            harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(50);
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 15m),
            cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));

        // ActiveThreshold = 2, TripThreshold = 0.5: two consecutive failures open the circuit breaker.
        await harness.Bus.PublishAsync(new FailOrderProcessing(orderId, "fail-1"), cancellationToken: TestContext.CancellationToken);
        await harness.Bus.PublishAsync(new FailOrderProcessing(orderId, "fail-2"), cancellationToken: TestContext.CancellationToken);

        IReadOnlyList<FaultedMessageRecord> initialFaults = await sagaHarness.Faulted.SelectAsync(
            record => record.Message is FailOrderProcessing f && f.OrderId == orderId,
            TestContext.CancellationToken);
        Assert.IsGreaterThanOrEqualTo(2, initialFaults.Count);

        // Next delivery must fast-fail with CircuitBreakerOpenException without executing the saga activity.
        await harness.Bus.PublishAsync(new FailOrderProcessing(orderId, "fail-3"), cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.Faulted.AnyAsync(
            record => record.Exception is CircuitBreakerOpenException
                && record.Message is FailOrderProcessing f
                && f.Reason == "fail-3",
            TestContext.CancellationToken));

        await harness.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task SqliteOutboxInbox_WithSagaTestHarness_CommitsAndRollsBackAtomically()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var clock = new ManualTimeProvider();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<HarnessSagaDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddEntityFrameworkOutbox<HarnessSagaDbContext>(o =>
            {
                o.UseGenericPolling();
                o.UseBusOutbox();
                o.DisableDeliveryService = true;
            });
            cfg.UseEntityFrameworkInbox<HarnessSagaDbContext>();
            cfg.AddSagaStateMachine<OrderSagaStateMachine, OrderSagaState, OrderSagaDefinition>()
                .EntityFrameworkRepository<OrderSagaState, HarnessSagaDbContext>();
            cfg.ConfigureEndpoints();
        }, harnessOptions =>
        {
            harnessOptions.TimeProvider = clock;
            harnessOptions.TestTimeout = TimeSpan.FromSeconds(5);
            harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(50);
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 99m),
            cancellationToken: TestContext.CancellationToken);

        // Wait for both saga observation and consumer completion before opening a separate DbContext scope.
        Assert.IsTrue(await sagaHarness.Created.AnyAsync(orderId, TestContext.CancellationToken));
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));
        Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<OrderSubmitted>(msg => msg.OrderId == orderId, TestContext.CancellationToken));

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<HarnessSagaDbContext>();
            Assert.AreEqual(1, await db.Set<OrderSagaState>().CountAsync(s => s.CorrelationId == orderId, TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(s => s.ProcessedAtUtc != null, TestContext.CancellationToken));
        }

        // Trigger a fault inside the saga; saga mutation, outbox message, and inbox state must stay unchanged.
        await harness.Bus.PublishAsync(
            new FailOrderProcessing(orderId, "rollback"),
            cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.Faulted.AnyAsync<FailOrderProcessing>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<HarnessSagaDbContext>();
            OrderSagaState persisted = await db.Set<OrderSagaState>()
                .SingleAsync(s => s.CorrelationId == orderId, TestContext.CancellationToken);
            Assert.AreEqual(sagaHarness.StateMachine.AwaitingPayment.Name, persisted.CurrentState);
            Assert.AreEqual(1, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(s => s.ProcessedAtUtc != null, TestContext.CancellationToken));
        }

        await harness.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task FrozenManualTimeProvider_ProbesTimeOutViaWallClockWithoutDeadlocking()
    {
        var frozenClock = new ManualTimeProvider();
        DateTimeOffset initialTime = frozenClock.GetUtcNow();

        await using HarnessHost host = await CreateHostAsync<OrderSagaStateMachine, OrderSagaState>(
            frozenClock,
            useEntityFramework: false,
            testTimeout: TimeSpan.FromMilliseconds(150),
            inactivityTimeout: TimeSpan.FromMilliseconds(40));

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            host.Harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await host.Harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 50m),
            cancellationToken: TestContext.CancellationToken);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));

        // Do NOT advance frozenClock — probes waiting for unmet state/deletion MUST return via wall-clock timeout.
        Guid? missingState = await sagaHarness.ExistsAsync(orderId, sagaHarness.StateMachine.Cancelled, TestContext.CancellationToken);
        Assert.IsNull(missingState);

        bool enteredCancelled = await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.Cancelled, TestContext.CancellationToken);
        Assert.IsFalse(enteredCancelled);

        bool notExistsWhileActive = await sagaHarness.NotExistsAsync(orderId, TestContext.CancellationToken);
        Assert.IsFalse(notExistsWhileActive);

        Assert.AreEqual(initialTime, frozenClock.GetUtcNow());
    }

    [TestMethod]
    public async Task PreSeededSaga_IsDiscoveredViaQueryRepository_InExistsAndContainsInStateAsync()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var clock = new ManualTimeProvider();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<HarnessSagaDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddSagaStateMachine<OrderSagaStateMachine, OrderSagaState, OrderSagaDefinition>()
                .EntityFrameworkRepository<OrderSagaState, HarnessSagaDbContext>();
            cfg.ConfigureEndpoints();
        }, harnessOptions =>
        {
            harnessOptions.TimeProvider = clock;
            harnessOptions.TestTimeout = TimeSpan.FromMilliseconds(250);
            harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(40);
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        Guid seededId = Guid.CreateVersion7();
        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<HarnessSagaDbContext>();
            db.Set<OrderSagaState>().Add(new OrderSagaState
            {
                CorrelationId = seededId,
                CurrentState = "AwaitingPayment",
                Version = 1,
                TotalAmount = 321m,
            });
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid? exists = await sagaHarness.ExistsAsync(seededId, TestContext.CancellationToken);
        Assert.AreEqual(seededId, exists);
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(seededId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));
        Assert.IsFalse(await sagaHarness.NotExistsAsync(seededId, TestContext.CancellationToken));

        await harness.StopAsync(TestContext.CancellationToken);
    }

    private async Task RunOrderPaymentBeforeTimeoutWorkflowAsync(bool useEntityFramework)
    {
        var clock = new ManualTimeProvider();
        await using HarnessHost host = await CreateHostAsync<OrderSagaStateMachine, OrderSagaState>(
            clock,
            useEntityFramework);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            host.Harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await host.Harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 149.95m),
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.Created.AnyAsync(orderId, TestContext.CancellationToken));
        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));
        Assert.IsTrue(sagaHarness.Contains(orderId));
        Assert.IsTrue(sagaHarness.ContainsInState(orderId, sagaHarness.StateMachine.AwaitingPayment));
        Assert.AreEqual(orderId, await sagaHarness.ExistsAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));

        Assert.IsTrue(await host.Harness.Scheduled.AnyAsync<PaymentExpired>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));
        Assert.AreEqual(1, host.Harness.GetPendingScheduledMessageCount());

        await host.Harness.Bus.PublishAsync(
            new PaymentReceived(orderId),
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<PaymentReceived>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));
        Assert.IsTrue(await sagaHarness.NotExistsAsync(orderId, TestContext.CancellationToken));
        Assert.IsTrue(sagaHarness.Created.Contains(orderId));
        Assert.IsFalse(sagaHarness.Contains(orderId));
        Assert.AreEqual(0, host.Harness.GetPendingScheduledMessageCount());

        if (useEntityFramework)
        {
            await using AsyncServiceScope scope = host.Provider.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<HarnessSagaDbContext>();
            Assert.AreEqual(0, await db.Set<OrderSagaState>().CountAsync(s => s.CorrelationId == orderId, TestContext.CancellationToken));
        }
    }

    private async Task RunOrderTimeoutWorkflowAsync(bool useEntityFramework)
    {
        var clock = new ManualTimeProvider();
        await using HarnessHost host = await CreateHostAsync<OrderSagaStateMachine, OrderSagaState>(
            clock,
            useEntityFramework);

        ISagaStateMachineTestHarness<OrderSagaStateMachine, OrderSagaState> sagaHarness =
            host.Harness.GetSagaStateMachineHarness<OrderSagaStateMachine, OrderSagaState>();

        Guid orderId = Guid.CreateVersion7();
        await host.Harness.Bus.PublishAsync(
            new OrderSubmitted(orderId, 42m),
            cancellationToken: TestContext.CancellationToken);

        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment, TestContext.CancellationToken));
        Assert.IsTrue(await host.Harness.Scheduled.AnyAsync<PaymentExpired>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));
        Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<OrderSubmitted>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));

        clock.Advance(PaymentTimeoutDelay);

        Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.Cancelled, TestContext.CancellationToken));
        Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<PaymentExpired>(
            msg => msg.OrderId == orderId,
            TestContext.CancellationToken));
        Assert.AreEqual(0, host.Harness.GetPendingScheduledMessageCount());

        if (useEntityFramework)
        {
            await using AsyncServiceScope scope = host.Provider.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<HarnessSagaDbContext>();
            OrderSagaState persisted = await db.Set<OrderSagaState>()
                .SingleAsync(s => s.CorrelationId == orderId, TestContext.CancellationToken);
            Assert.AreEqual(sagaHarness.StateMachine.Cancelled.Name, persisted.CurrentState);
        }
    }

    private async Task<HarnessHost> CreateHostAsync<TStateMachine, TState>(
        ManualTimeProvider clock,
        bool useEntityFramework,
        TimeSpan? testTimeout = null,
        TimeSpan? inactivityTimeout = null)
        where TStateMachine : ServiceBrokerStateMachine<TState>, new()
        where TState : class, ISagaState
    {
        SqliteConnection? connection = null;
        var services = new ServiceCollection();
        services.AddLogging();

        if (useEntityFramework)
        {
            connection = CreateOpenSqliteConnection();
            services.AddDbContext<HarnessSagaDbContext>(o => o.UseSqlite(connection));
        }

        services.AddServiceBrokerTestHarness(cfg =>
        {
            var sagaRegistration = cfg.AddSagaStateMachine<TStateMachine, TState, OrderSagaDefinitionForState<TState>>();
            if (useEntityFramework)
            {
                sagaRegistration.EntityFrameworkRepository<TState, HarnessSagaDbContext>();
            }
            else
            {
                sagaRegistration.InMemoryRepository();
            }

            cfg.ConfigureEndpoints();
        }, harnessOptions =>
        {
            harnessOptions.TimeProvider = clock;
            harnessOptions.TestTimeout = testTimeout ?? TimeSpan.FromSeconds(5);
            harnessOptions.TestInactivityTimeout = inactivityTimeout ?? TimeSpan.FromMilliseconds(50);
        });

        ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        if (useEntityFramework)
        {
            await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);
        }

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);
        return new HarnessHost(provider, harness, connection);
    }

    private static SqliteConnection CreateOpenSqliteConnection()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    private static async Task EnsureDatabaseCreatedAsync(IServiceProvider provider, CancellationToken cancellationToken)
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<HarnessSagaDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    private sealed record OrderSubmitted(Guid OrderId, decimal TotalAmount);

    private sealed record PaymentReceived(Guid OrderId);

    private sealed record PaymentExpired(Guid OrderId);

    private sealed record ReschedulePaymentTimeout(Guid OrderId, TimeSpan NewDelay);

    private sealed record InventoryReserved(Guid OrderId);

    private sealed record FraudCheckPassed(Guid OrderId);

    private sealed record GetOrderStatus(Guid OrderId);

    private sealed record OrderStatusResponse(Guid OrderId, bool Found, string Status, decimal TotalAmount);

    private sealed record FailOrderProcessing(Guid OrderId, string Reason);

    private sealed class OrderSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }

        public string CurrentState { get; set; } = string.Empty;

        public int Version { get; set; }

        public decimal TotalAmount { get; set; }

        public Guid? PaymentTimeoutTokenId { get; set; }

        public int ReadinessBits { get; set; }

        public int ReadyTransitions { get; set; }
    }

    private sealed class OrderSagaStateMachine : ServiceBrokerStateMachine<OrderSagaState>
    {
        public SagaState AwaitingPayment { get; private set; } = null!;

        public SagaState ReadyToShip { get; private set; } = null!;

        public SagaState Paid { get; private set; } = null!;

        public SagaState Cancelled { get; private set; } = null!;

        public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;

        public SagaEvent<PaymentReceived> PaymentReceived { get; private set; } = null!;

        public SagaEvent<ReschedulePaymentTimeout> RescheduleTimeout { get; private set; } = null!;

        public SagaEvent<InventoryReserved> InventoryReserved { get; private set; } = null!;

        public SagaEvent<FraudCheckPassed> FraudCheckPassed { get; private set; } = null!;

        public SagaEvent OrderReady { get; private set; } = null!;

        public SagaEvent<GetOrderStatus> GetOrderStatus { get; private set; } = null!;

        public SagaEvent<FailOrderProcessing> FailOrder { get; private set; } = null!;

        public SagaSchedule<OrderSagaState, PaymentExpired> PaymentTimeout { get; private set; } = null!;

        public OrderSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);

            Event(() => OrderSubmitted, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => PaymentReceived, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => RescheduleTimeout, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => InventoryReserved, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => FraudCheckPassed, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => FailOrder, x => x.CorrelateById(c => c.Message.OrderId));
            Event(() => GetOrderStatus, x =>
            {
                x.CorrelateById(c => c.Message.OrderId);
                x.OnMissingInstance(m => m.ExecuteAsync(ctx =>
                    ctx.RespondAsync(new OrderStatusResponse(ctx.Message.OrderId, Found: false, "NotFound", 0m))));
            });

            Schedule(() => PaymentTimeout, x => x.PaymentTimeoutTokenId, s => s.Delay = PaymentTimeoutDelay);
            CompositeEvent(() => OrderReady, x => x.ReadinessBits, InventoryReserved, FraudCheckPassed);

            Initially(
                When(OrderSubmitted)
                    .Then(ctx => ctx.Saga.TotalAmount = ctx.Message.TotalAmount)
                    .Schedule(PaymentTimeout, ctx => new PaymentExpired(ctx.Saga.CorrelationId))
                    .TransitionTo(AwaitingPayment));

            During(AwaitingPayment,
                When(PaymentReceived)
                    .Unschedule(PaymentTimeout)
                    .TransitionTo(Paid)
                    .Finalize(),
                When(PaymentTimeout.Received)
                    .TransitionTo(Cancelled),
                When(RescheduleTimeout)
                    .Schedule(
                        PaymentTimeout,
                        ctx => new PaymentExpired(ctx.Saga.CorrelationId),
                        ctx => ctx.Message.NewDelay),
                When(OrderReady)
                    .Then(ctx => ctx.Saga.ReadyTransitions++)
                    .TransitionTo(ReadyToShip),
                When(FailOrder)
                    .Then(ctx => throw new InvalidOperationException(ctx.Message.Reason)));

            DuringAny(
                When(GetOrderStatus)
                    .RespondAsync(ctx => Task.FromResult(new OrderStatusResponse(
                        ctx.Saga.CorrelationId,
                        Found: true,
                        ctx.Saga.CurrentState,
                        ctx.Saga.TotalAmount))));

            SetCompletedWhenFinalized();
        }
    }

    private sealed class OrderSagaDefinition : SagaDefinition<OrderSagaState>
    {
        public const string Name = "order-saga-harness";

        public OrderSagaDefinition()
        {
            EndpointName = Name;
            PublishFaults = true;
        }
    }

    private sealed class OrderSagaDefinitionForState<TState> : SagaDefinition<TState>
        where TState : class, ISagaState
    {
        public OrderSagaDefinitionForState()
        {
            EndpointName = OrderSagaDefinition.Name;
            PublishFaults = true;
        }
    }

    private sealed class CircuitBreakerOrderSagaDefinition : SagaDefinition<OrderSagaState>
    {
        public CircuitBreakerOrderSagaDefinition()
        {
            EndpointName = "order-saga-cb";
            PublishFaults = true;
        }

        protected override void ConfigureSaga(IReceiveEndpointConfigurator endpointConfigurator)
        {
            endpointConfigurator.UseCircuitBreaker(cb =>
            {
                cb.ActiveThreshold = 2;
                cb.TripThreshold = 0.5;
                cb.ResetInterval = TimeSpan.FromMinutes(1);
                cb.TrackingPeriod = TimeSpan.FromMinutes(1);
            });
        }
    }

    private sealed class HarnessSagaDbContext(DbContextOptions<HarnessSagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            base.OnModelCreating(modelBuilder);
            modelBuilder.AddServiceBrokerOutboxInboxEntities(o => o.EnableFilteredIndexes = false);
            modelBuilder.AddServiceBrokerSagaState<OrderSagaState>();
        }
    }

    private sealed class TransactionHoldingInterceptor : DbTransactionInterceptor
    {
        private readonly Lock _gate = new();
        private TaskCompletionSource? _started;
        private TaskCompletionSource? _release;

        public void ArmNextTransaction()
        {
            lock (_gate)
            {
                _started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        public Task WaitForTransactionStartedAsync(CancellationToken cancellationToken)
        {
            TaskCompletionSource? started;
            lock (_gate)
            {
                started = _started;
            }

            return started is null
                ? Task.CompletedTask
                : started.Task.WaitAsync(cancellationToken);
        }

        public void Release()
        {
            TaskCompletionSource? release;
            lock (_gate)
            {
                release = _release;
                _started = null;
                _release = null;
            }

            release?.TrySetResult();
        }

        public override async ValueTask<DbTransaction> TransactionStartedAsync(
            DbConnection connection,
            TransactionEndEventData eventData,
            DbTransaction result,
            CancellationToken cancellationToken = default)
        {
            TaskCompletionSource? started;
            TaskCompletionSource? release;
            lock (_gate)
            {
                started = _started;
                release = _release;
            }

            if (started is not null && release is not null)
            {
                started.TrySetResult();
                await release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            return result;
        }
    }

    private sealed class HarnessHost(ServiceProvider provider, ITestHarness harness, SqliteConnection? connection)
        : IAsyncDisposable
    {
        public ServiceProvider Provider { get; } = provider;

        public ITestHarness Harness { get; } = harness;

        public async ValueTask DisposeAsync()
        {
            await Harness.StopAsync(CancellationToken.None);
            await Provider.DisposeAsync();
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }
        }
    }
}
