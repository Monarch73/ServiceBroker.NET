using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Activities;
using ServiceBroker.Net.Sagas.Diagnostics;
using ServiceBroker.Net.Sagas.Exceptions;
using ServiceBroker.Net.Sagas.Persistence;
using ServiceBroker.Net.Sagas.Runtime;

namespace ServiceBroker.Net.Tests.Unit.Sagas;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SagaRuntimeAndInMemoryTests
{
    private static readonly string[] ExpectedPipelineTrace =
    [
        "if-high",
        "if-else-async-high",
        "switch-gold",
        "typed-activity:gold",
        "untyped-activity",
    ];

    private static readonly string[] ExpectedObserverEvents =
    [
        "created:persisted-v1",
        "transitioned:Initial->Active:persisted-v1",
        "updated:count=1",
    ];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task LifecycleHooks_ExecuteInExactOrder_AndSkipOnSelfTransition()
    {
        using ServiceProvider provider = BuildProvider<LifecycleStateMachine, LifecycleState>();
        Guid sagaId = Guid.CreateVersion7();

        await DispatchAsync<LifecycleStateMachine, LifecycleState, StartEvent>(
            provider,
            new StartEvent(sagaId));

        await DispatchAsync<LifecycleStateMachine, LifecycleState, SelfEvent>(
            provider,
            new SelfEvent(sagaId));

        await DispatchAsync<LifecycleStateMachine, LifecycleState, CompleteEvent>(
            provider,
            new CompleteEvent(sagaId));

        LifecycleState? persisted = await FindByIdAsync<LifecycleState>(provider, sagaId);
        Assert.IsNotNull(persisted);
        Assert.AreEqual("Final", persisted.CurrentState);
        Assert.AreEqual(3, persisted.Version);

        string[] expected =
        [
            "Leave:Initial",
            "LeaveAny:Initial",
            "Enter:Active",
            "EnterAny:Active",
            "Self",
            "Leave:Active",
            "LeaveAny:Active",
            "Enter:Final",
            "EnterAny:Final",
            "Finally",
        ];
        CollectionAssert.AreEqual(expected, persisted.Log);
    }

    [TestMethod]
    public async Task TransitionLoop_ExceedingMaxDepth_ThrowsSagaException()
    {
        using ServiceProvider provider = BuildProvider<LoopingStateMachine, SimpleSagaState>();
        Guid sagaId = Guid.CreateVersion7();

        await Assert.ThrowsAsync<SagaException>(() =>
            DispatchAsync<LoopingStateMachine, SimpleSagaState, StartEvent>(provider, new StartEvent(sagaId)));

        SimpleSagaState? persisted = await FindByIdAsync<SimpleSagaState>(provider, sagaId);
        Assert.IsNull(persisted);
    }

    [TestMethod]
    public async Task SetCompletedWhenFinalized_DeletesRow_IncludingInitialToFinal()
    {
        using ServiceProvider provider = BuildProvider<DeleteOnFinalizeStateMachine, SimpleSagaState>();

        Guid multiStepId = Guid.CreateVersion7();
        await DispatchAsync<DeleteOnFinalizeStateMachine, SimpleSagaState, StartEvent>(provider, new StartEvent(multiStepId));
        Assert.IsNotNull(await FindByIdAsync<SimpleSagaState>(provider, multiStepId));

        await DispatchAsync<DeleteOnFinalizeStateMachine, SimpleSagaState, CompleteEvent>(provider, new CompleteEvent(multiStepId));
        Assert.IsNull(await FindByIdAsync<SimpleSagaState>(provider, multiStepId));

        // Single-event initial -> final transition must not leave an orphaned row.
        Guid instantId = Guid.CreateVersion7();
        await DispatchAsync<DeleteOnFinalizeStateMachine, SimpleSagaState, InstantFinishEvent>(provider, new InstantFinishEvent(instantId));
        Assert.IsNull(await FindByIdAsync<SimpleSagaState>(provider, instantId));
    }

    [TestMethod]
    public async Task SetCompletedPredicate_DeletesWhenPredicateMatches()
    {
        using ServiceProvider provider = BuildProvider<CustomCompletedStateMachine, SimpleSagaState>();
        Guid sagaId = Guid.CreateVersion7();

        await DispatchAsync<CustomCompletedStateMachine, SimpleSagaState, StartEvent>(provider, new StartEvent(sagaId));
        Assert.IsNotNull(await FindByIdAsync<SimpleSagaState>(provider, sagaId));

        await DispatchAsync<CustomCompletedStateMachine, SimpleSagaState, CompleteEvent>(provider, new CompleteEvent(sagaId));
        Assert.IsNull(await FindByIdAsync<SimpleSagaState>(provider, sagaId));
    }

    [TestMethod]
    public async Task CompositeEvent_FiresOnce_OnOutOfOrderCompletion_AndIgnoresDuplicates()
    {
        using ServiceProvider provider = BuildProvider<CompositeForkJoinStateMachine, CompositeSagaState>();
        Guid sagaId = Guid.CreateVersion7();

        await DispatchAsync<CompositeForkJoinStateMachine, CompositeSagaState, StartEvent>(provider, new StartEvent(sagaId));
        await DispatchAsync<CompositeForkJoinStateMachine, CompositeSagaState, BranchBEvent>(provider, new BranchBEvent(sagaId));
        await DispatchAsync<CompositeForkJoinStateMachine, CompositeSagaState, BranchBEvent>(provider, new BranchBEvent(sagaId));

        CompositeSagaState? mid = await FindByIdAsync<CompositeSagaState>(provider, sagaId);
        Assert.IsNotNull(mid);
        Assert.AreEqual("Waiting", mid.CurrentState);
        Assert.AreEqual(0, mid.CompositeFireCount);

        await DispatchAsync<CompositeForkJoinStateMachine, CompositeSagaState, BranchAEvent>(provider, new BranchAEvent(sagaId));
        await DispatchAsync<CompositeForkJoinStateMachine, CompositeSagaState, BranchAEvent>(provider, new BranchAEvent(sagaId));
        await DispatchAsync<CompositeForkJoinStateMachine, CompositeSagaState, BranchBEvent>(provider, new BranchBEvent(sagaId));

        CompositeSagaState? done = await FindByIdAsync<CompositeSagaState>(provider, sagaId);
        Assert.IsNotNull(done);
        Assert.AreEqual("Ready", done.CurrentState);
        Assert.AreEqual(1, done.CompositeFireCount);
    }

    [TestMethod]
    public async Task CompositeEvent_WithIncludeInitial_CanCreateSagaFromConstituentEvent()
    {
        using ServiceProvider provider = BuildProvider<CompositeInitialStateMachine, CompositeSagaState>();
        Guid sagaId = Guid.CreateVersion7();

        await DispatchAsync<CompositeInitialStateMachine, CompositeSagaState, BranchAEvent>(provider, new BranchAEvent(sagaId));
        CompositeSagaState? first = await FindByIdAsync<CompositeSagaState>(provider, sagaId);
        Assert.IsNotNull(first);
        Assert.AreEqual("Initial", first.CurrentState);
        Assert.AreEqual(0, first.CompositeFireCount);

        await DispatchAsync<CompositeInitialStateMachine, CompositeSagaState, BranchBEvent>(provider, new BranchBEvent(sagaId));
        CompositeSagaState? ready = await FindByIdAsync<CompositeSagaState>(provider, sagaId);
        Assert.IsNotNull(ready);
        Assert.AreEqual("Ready", ready.CurrentState);
        Assert.AreEqual(1, ready.CompositeFireCount);
    }

    [TestMethod]
    public async Task ActivityPipeline_BranchingSwitchDiActivityAndRespond_WorkAsExpected()
    {
        using ServiceProvider provider = BuildProvider<PipelineStateMachine, PipelineSagaState>(services =>
        {
            services.AddScoped<TagSagaActivity>();
            services.AddScoped<RecordMessageActivity>();
        });

        Guid sagaId = Guid.CreateVersion7();
        var startCtx = new FakeConsumeContext<PipelineStartEvent>(
            new PipelineStartEvent(sagaId, Amount: 150, Tier: "gold"),
            TestContext.CancellationToken);

        await DispatchContextAsync<PipelineStateMachine, PipelineSagaState, PipelineStartEvent>(provider, startCtx);

        PipelineSagaState? state = await FindByIdAsync<PipelineSagaState>(provider, sagaId);
        Assert.IsNotNull(state);
        CollectionAssert.AreEqual(ExpectedPipelineTrace, state.Trace);
        Assert.HasCount(1, startCtx.Responses);
        Assert.AreEqual("ack-gold", ((AckResponse)startCtx.Responses[0]).Status);
    }

    [TestMethod]
    public async Task CatchActivity_HandlesDomainException_AndNeverSwallowsCancellationOrConcurrency()
    {
        using ServiceProvider provider = BuildProvider<CatchStateMachine, SimpleSagaState>();
        Guid domainId = Guid.CreateVersion7();
        await DispatchAsync<CatchStateMachine, SimpleSagaState, StartEvent>(provider, new StartEvent(domainId));
        await DispatchAsync<CatchStateMachine, SimpleSagaState, FailEvent>(
            provider,
            new FailEvent(domainId, "domain"));
        SimpleSagaState? recovered = await FindByIdAsync<SimpleSagaState>(provider, domainId);
        Assert.IsNotNull(recovered);
        Assert.AreEqual("Recovered", recovered.CurrentState);

        Guid concurrencyId = Guid.CreateVersion7();
        await DispatchAsync<CatchStateMachine, SimpleSagaState, StartEvent>(provider, new StartEvent(concurrencyId));
        await Assert.ThrowsExactlyAsync<SagaConcurrencyException>(() =>
            DispatchAsync<CatchStateMachine, SimpleSagaState, FailEvent>(
                provider,
                new FailEvent(concurrencyId, "concurrency")));

        Guid cancelId = Guid.CreateVersion7();
        await DispatchAsync<CatchStateMachine, SimpleSagaState, StartEvent>(provider, new StartEvent(cancelId));
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            DispatchAsync<CatchStateMachine, SimpleSagaState, FailEvent>(
                provider,
                new FailEvent(cancelId, "cancel"),
                cancellationToken: cts.Token));
    }

    [TestMethod]
    public async Task MissingInstanceAndUnhandledEventPolicies_BehaveAsConfigured()
    {
        using ServiceProvider provider = BuildProvider<PolicyStateMachine, SimpleSagaState>();
        Guid missingId = Guid.CreateVersion7();

        await Assert.ThrowsExactlyAsync<SagaNotFoundException>(() =>
            DispatchAsync<PolicyStateMachine, SimpleSagaState, FaultMissingEvent>(provider, new FaultMissingEvent(missingId)));

        // Discard missing instance succeeds silently.
        await DispatchAsync<PolicyStateMachine, SimpleSagaState, DiscardMissingEvent>(provider, new DiscardMissingEvent(missingId));

        // ExecuteAsync missing instance responds directly.
        var execMissingCtx = new FakeConsumeContext<ExecuteMissingEvent>(
            new ExecuteMissingEvent(missingId),
            TestContext.CancellationToken);
        await DispatchContextAsync<PolicyStateMachine, SimpleSagaState, ExecuteMissingEvent>(provider, execMissingCtx);
        Assert.HasCount(1, execMissingCtx.Responses);
        Assert.AreEqual("missing-handled", ((AckResponse)execMissingCtx.Responses[0]).Status);

        // Unhandled event defaults to Throw unless ignored per-state.
        Guid existingId = Guid.CreateVersion7();
        await DispatchAsync<PolicyStateMachine, SimpleSagaState, StartEvent>(provider, new StartEvent(existingId));
        await DispatchAsync<PolicyStateMachine, SimpleSagaState, IgnoredInActiveEvent>(provider, new IgnoredInActiveEvent(existingId));

        await Assert.ThrowsExactlyAsync<SagaUnhandledEventException>(() =>
            DispatchAsync<PolicyStateMachine, SimpleSagaState, FaultMissingEvent>(provider, new FaultMissingEvent(existingId)));

        // Machine-level Ignore policy ACKs unhandled events cleanly.
        using ServiceProvider ignoreProvider = BuildProvider<IgnoreUnhandledStateMachine, SimpleSagaState>();
        Guid ignoreId = Guid.CreateVersion7();
        await DispatchAsync<IgnoreUnhandledStateMachine, SimpleSagaState, StartEvent>(ignoreProvider, new StartEvent(ignoreId));
        await DispatchAsync<IgnoreUnhandledStateMachine, SimpleSagaState, CompleteEvent>(ignoreProvider, new CompleteEvent(ignoreId));
    }

    [TestMethod]
    public async Task Correlation_RejectsEmptyGuid_AndTreatsNullCorrelateByAsMissing()
    {
        using ServiceProvider provider = BuildProvider<CorrelationStateMachine, ExternalKeySagaState>();

        await Assert.ThrowsExactlyAsync<SagaCorrelationException>(() =>
            DispatchAsync<CorrelationStateMachine, ExternalKeySagaState, StartEvent>(provider, new StartEvent(Guid.Empty)));

        Guid sagaId = Guid.CreateVersion7();
        await DispatchAsync<CorrelationStateMachine, ExternalKeySagaState, ExternalStartEvent>(
            provider,
            new ExternalStartEvent(sagaId, "EXT-42"));

        // Null external key must not match anything (treated as missing and discarded).
        await DispatchAsync<CorrelationStateMachine, ExternalKeySagaState, ExternalUpdateEvent>(
            provider,
            new ExternalUpdateEvent(null));

        ExternalKeySagaState? found = await FindByIdAsync<ExternalKeySagaState>(provider, sagaId);
        Assert.IsNotNull(found);
        Assert.AreEqual("EXT-42", found.ExternalKey);
        Assert.AreEqual(0, found.UpdateCount);

        await DispatchAsync<CorrelationStateMachine, ExternalKeySagaState, ExternalUpdateEvent>(
            provider,
            new ExternalUpdateEvent("EXT-42"));

        ExternalKeySagaState? updated = await FindByIdAsync<ExternalKeySagaState>(provider, sagaId);
        Assert.IsNotNull(updated);
        Assert.AreEqual(1, updated.UpdateCount);
    }

    [TestMethod]
    public async Task Scheduling_DefaultSendPublishDestinationRescheduleUnscheduleAndStaleGuard()
    {
        var recordedLogs = new List<int>();
        long staleMetricCount = 0;
        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Name == "servicebroker.sagas.stale_schedules_ignored")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, _, _) =>
            Interlocked.Add(ref staleMetricCount, measurement));
        meterListener.Start();

        var fakeScope = new FakeConsumeOutgoingScope { CurrentEndpointName = "orders-host" };
        using ServiceProvider provider = BuildProvider<SchedulingStateMachine, ScheduledSagaState>(services =>
        {
            services.AddLogging(static builder => builder.SetMinimumLevel(LogLevel.Debug));
            services.AddScoped<IBrokerConsumeOutgoingScope>(_ => fakeScope);
            services.AddSingleton<ILoggerProvider>(new CapturingLoggerProvider(recordedLogs));
        });

        Guid sagaId = Guid.CreateVersion7();
        var startCtx = new FakeConsumeContext<StartEvent>(new StartEvent(sagaId), TestContext.CancellationToken);
        await DispatchContextAsync<SchedulingStateMachine, ScheduledSagaState, StartEvent>(provider, startCtx);

        Assert.HasCount(2, startCtx.ScheduledSends);
        FakeScheduledSend firstSend = startCtx.ScheduledSends.Single(static s => s.EndpointName == "orders-host");
        Assert.AreEqual("orders-host", firstSend.EndpointName);
        Assert.AreEqual(sagaId, firstSend.CorrelationId);
        Assert.AreEqual(sagaId.ToString("D"), firstSend.PartitionKey);
        Assert.IsNotNull(firstSend.ScheduleTokenId);
        Assert.AreEqual(firstSend.TokenId, firstSend.ScheduleTokenId);
        Assert.AreEqual(firstSend.TokenId.ToString("D"), firstSend.Headers[SagaHeaders.ScheduleTokenId]);

        Assert.HasCount(1, startCtx.ScheduledPublishes);
        Assert.AreEqual(1, startCtx.ScheduledSends.Count(static s => s.EndpointName == "custom-timeout-q"));

        // Reschedule cancels old token and persists new token.
        var rescheduleCtx = new FakeConsumeContext<RescheduleEvent>(new RescheduleEvent(sagaId), TestContext.CancellationToken);
        await DispatchContextAsync<SchedulingStateMachine, ScheduledSagaState, RescheduleEvent>(provider, rescheduleCtx);
        CollectionAssert.Contains(rescheduleCtx.CancelledTokens, firstSend.TokenId);

        ScheduledSagaState? afterReschedule = await FindByIdAsync<ScheduledSagaState>(provider, sagaId);
        Assert.IsNotNull(afterReschedule);
        Assert.IsNotNull(afterReschedule.DefaultTimeoutTokenId);
        Assert.AreNotEqual(firstSend.TokenId, afterReschedule.DefaultTimeoutTokenId);

        // Stale timeout carrying old token header is discarded without clearing active token or changing state.
        var staleCtx = new FakeConsumeContext<DefaultTimeoutMessage>(
            new DefaultTimeoutMessage(sagaId),
            TestContext.CancellationToken)
        {
            CorrelationId = sagaId,
        };
        staleCtx.Headers[SagaHeaders.ScheduleTokenId] = firstSend.TokenId.ToString("D");
        await DispatchContextAsync<SchedulingStateMachine, ScheduledSagaState, DefaultTimeoutMessage>(provider, staleCtx);

        ScheduledSagaState? afterStale = await FindByIdAsync<ScheduledSagaState>(provider, sagaId);
        Assert.IsNotNull(afterStale);
        Assert.AreEqual("Waiting", afterStale.CurrentState);
        Assert.AreEqual(afterReschedule.DefaultTimeoutTokenId, afterStale.DefaultTimeoutTokenId);
        CollectionAssert.Contains(recordedLogs, SagaLogEventIds.SagaStaleScheduleIgnored);
        Assert.IsGreaterThanOrEqualTo(1, Interlocked.Read(ref staleMetricCount));

        // Unschedule without an active outgoing sink uses ConsumeContext directly even when IMessageScheduler is registered.
        var customScheduler = new FakeMessageScheduler();
        var nonSinkScope = new FakeConsumeOutgoingScope { CurrentEndpointName = "orders-host" };
        using ServiceProvider unschedProvider = BuildProvider<SchedulingStateMachine, ScheduledSagaState>(services =>
        {
            services.AddScoped<IBrokerConsumeOutgoingScope>(_ => nonSinkScope);
            services.AddScoped<IMessageScheduler>(_ => customScheduler);
        });
        await DispatchAsync<SchedulingStateMachine, ScheduledSagaState, StartEvent>(unschedProvider, new StartEvent(sagaId));
        ScheduledSagaState? scheduled = await FindByIdAsync<ScheduledSagaState>(unschedProvider, sagaId);
        Assert.IsNotNull(scheduled?.DefaultTimeoutTokenId);
        Guid tokenToCancel = scheduled.DefaultTimeoutTokenId.Value;

        var cancelCtx = new FakeConsumeContext<CancelTimerEvent>(new CancelTimerEvent(sagaId), TestContext.CancellationToken);
        await DispatchContextAsync<SchedulingStateMachine, ScheduledSagaState, CancelTimerEvent>(unschedProvider, cancelCtx);
        ScheduledSagaState? afterCancel = await FindByIdAsync<ScheduledSagaState>(unschedProvider, sagaId);
        Assert.IsNotNull(afterCancel);
        Assert.IsNull(afterCancel.DefaultTimeoutTokenId);
        CollectionAssert.Contains(cancelCtx.CancelledTokens, tokenToCancel);
        Assert.IsEmpty(customScheduler.CancelledTokens);

        // Unschedule with an active outgoing sink delegates to scoped IMessageScheduler.
        var sinkScope = new FakeConsumeOutgoingScope
        {
            CurrentEndpointName = "orders-host",
            CurrentSink = FakeConsumeOutgoingScope.NoOpOutgoingSink.Instance,
        };
        var sinkScheduler = new FakeMessageScheduler();
        Guid sinkSagaId = Guid.CreateVersion7();
        using ServiceProvider sinkUnschedProvider = BuildProvider<SchedulingStateMachine, ScheduledSagaState>(services =>
        {
            services.AddScoped<IBrokerConsumeOutgoingScope>(_ => sinkScope);
            services.AddScoped<IMessageScheduler>(_ => sinkScheduler);
        });
        await DispatchAsync<SchedulingStateMachine, ScheduledSagaState, StartEvent>(sinkUnschedProvider, new StartEvent(sinkSagaId));
        ScheduledSagaState? sinkScheduled = await FindByIdAsync<ScheduledSagaState>(sinkUnschedProvider, sinkSagaId);
        Assert.IsNotNull(sinkScheduled?.DefaultTimeoutTokenId);
        Guid sinkTokenToCancel = sinkScheduled.DefaultTimeoutTokenId.Value;

        var sinkCancelCtx = new FakeConsumeContext<CancelTimerEvent>(new CancelTimerEvent(sinkSagaId), TestContext.CancellationToken);
        await DispatchContextAsync<SchedulingStateMachine, ScheduledSagaState, CancelTimerEvent>(sinkUnschedProvider, sinkCancelCtx);
        ScheduledSagaState? afterSinkCancel = await FindByIdAsync<ScheduledSagaState>(sinkUnschedProvider, sinkSagaId);
        Assert.IsNotNull(afterSinkCancel);
        Assert.IsNull(afterSinkCancel.DefaultTimeoutTokenId);
        CollectionAssert.Contains(sinkScheduler.CancelledTokens, sinkTokenToCancel);
        Assert.IsEmpty(sinkCancelCtx.CancelledTokens);

        // Headerless manual timeout message bypasses stale-token guard and executes normally.
        var manualCtx = new FakeConsumeContext<DefaultTimeoutMessage>(
            new DefaultTimeoutMessage(sagaId),
            TestContext.CancellationToken)
        {
            CorrelationId = sagaId,
        };
        await DispatchContextAsync<SchedulingStateMachine, ScheduledSagaState, DefaultTimeoutMessage>(
            unschedProvider,
            manualCtx);
        ScheduledSagaState? afterManual = await FindByIdAsync<ScheduledSagaState>(unschedProvider, sagaId);
        Assert.IsNotNull(afterManual);
        Assert.AreEqual("TimedOut", afterManual.CurrentState);
    }

    [TestMethod]
    public async Task InMemoryRepository_SerializesSameId_ParallelizesDistinctIds_AndRollsBackOnFailure()
    {
        var fakeScope = new FakeConsumeOutgoingScope();
        using ServiceProvider provider = BuildProvider<ConcurrencyStateMachine, CounterSagaState>(services =>
        {
            services.AddScoped<IBrokerConsumeOutgoingScope>(_ => fakeScope);
        });

        // Same CorrelationId: 20 concurrent increments must yield exact count 20.
        Guid sharedId = Guid.CreateVersion7();
        await DispatchAsync<ConcurrencyStateMachine, CounterSagaState, StartEvent>(provider, new StartEvent(sharedId));

        Task[] increments = Enumerable.Range(0, 20)
            .Select(_ => DispatchAsync<ConcurrencyStateMachine, CounterSagaState, IncrementEvent>(provider, new IncrementEvent(sharedId)))
            .ToArray();
        await Task.WhenAll(increments);

        CounterSagaState? afterIncrements = await FindByIdAsync<CounterSagaState>(provider, sharedId);
        Assert.IsNotNull(afterIncrements);
        Assert.AreEqual(20, afterIncrements.Count);

        // Distinct CorrelationIds run in parallel (barrier deadlocks if serialized globally).
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Guid idA = Guid.CreateVersion7();
        Guid idB = Guid.CreateVersion7();
        await DispatchAsync<ConcurrencyStateMachine, CounterSagaState, StartEvent>(provider, new StartEvent(idA));
        await DispatchAsync<ConcurrencyStateMachine, CounterSagaState, StartEvent>(provider, new StartEvent(idB));

        Task barrierA = DispatchAsync<ConcurrencyStateMachine, CounterSagaState, BarrierEvent>(
            provider,
            new BarrierEvent(idA, firstEntered, secondEntered));
        Task barrierB = DispatchAsync<ConcurrencyStateMachine, CounterSagaState, BarrierEvent>(
            provider,
            new BarrierEvent(idB, secondEntered, firstEntered));
        await Task.WhenAll(barrierA, barrierB).WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Failure rolls back partial mutations and clears buffered outgoing messages.
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            DispatchAsync<ConcurrencyStateMachine, CounterSagaState, MutateAndThrowEvent>(provider, new MutateAndThrowEvent(sharedId)));

        CounterSagaState? rolledBack = await FindByIdAsync<CounterSagaState>(provider, sharedId);
        Assert.IsNotNull(rolledBack);
        Assert.AreEqual(20, rolledBack.Count);
        Assert.AreEqual(1, fakeScope.ClearBufferedOutgoingCalls);

        // Verify CloneOnRead = false also restores snapshot cleanly on failure.
        using ServiceProvider noCloneProvider = BuildProvider<ConcurrencyStateMachine, CounterSagaState>(
            services => services.AddScoped<IBrokerConsumeOutgoingScope>(_ => fakeScope),
            repoOptions => repoOptions.CloneOnRead = false);
        Guid noCloneId = Guid.CreateVersion7();
        await DispatchAsync<ConcurrencyStateMachine, CounterSagaState, StartEvent>(noCloneProvider, new StartEvent(noCloneId));
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            DispatchAsync<ConcurrencyStateMachine, CounterSagaState, MutateAndThrowEvent>(noCloneProvider, new MutateAndThrowEvent(noCloneId)));

        CounterSagaState? noCloneRolledBack = await FindByIdAsync<CounterSagaState>(noCloneProvider, noCloneId);
        Assert.IsNotNull(noCloneRolledBack);
        Assert.AreEqual(0, noCloneRolledBack.Count);
    }

    [TestMethod]
    public async Task Observer_IsNotifiedStrictlyAfterCommit_AndNeverOnRollback()
    {
        var events = new List<string>();
        using ServiceProvider provider = BuildProvider<ConcurrencyStateMachine, CounterSagaState>(services =>
        {
            services.AddScoped<ISagaObserver<CounterSagaState>>(sp =>
                new VerifyingObserver(sp.GetRequiredService<ISagaQueryRepository<CounterSagaState>>(), events));
        });

        Guid sagaId = Guid.CreateVersion7();
        await DispatchAsync<ConcurrencyStateMachine, CounterSagaState, StartEvent>(provider, new StartEvent(sagaId));
        await DispatchAsync<ConcurrencyStateMachine, CounterSagaState, IncrementEvent>(provider, new IncrementEvent(sagaId));
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            DispatchAsync<ConcurrencyStateMachine, CounterSagaState, MutateAndThrowEvent>(provider, new MutateAndThrowEvent(sagaId)));

        CollectionAssert.AreEqual(ExpectedObserverEvents, events);
    }

    [TestMethod]
    public void Registration_ConfigureEndpointsGroupsIntoSingleQueue_AndRespectsPrecedence()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts => opts.ServiceAddress = new Uri("http://localhost:5000"));
            cfg.UseImmediateRetry(r => r.Interval(2, TimeSpan.FromMilliseconds(10)));
            cfg.AddSagaStateMachine<OrderSagaStateMachine, SimpleSagaState, OrderSagaDefinition>()
                .InMemoryRepository();
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateOnBuild = true,
            ValidateScopes = true,
        });

        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();
        Assert.HasCount(1, snapshot.Endpoints);
        ClientEndpointRegistration endpoint = snapshot.Endpoints[0];
        Assert.AreEqual("custom-orders", endpoint.EndpointName);
        Assert.AreEqual(6, endpoint.ConcurrencyLimit);
        Assert.AreEqual(1, OrderSagaDefinition.ConfigureSagaCallCount);
        Assert.HasCount(2, endpoint.ConsumerBindings);

        // Explicit ReceiveEndpoint overrides SagaDefinition without creating duplicate endpoint.
        var overrideServices = new ServiceCollection();
        overrideServices.AddLogging();
        overrideServices.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts => opts.ServiceAddress = new Uri("http://localhost:5000"));
            cfg.AddSagaStateMachine<OrderSagaStateMachine, SimpleSagaState, OrderSagaDefinition>()
                .InMemoryRepository();
            cfg.ReceiveEndpoint("explicit-orders", ep =>
            {
                ep.ConcurrencyLimit = 12;
                ep.ConfigureSaga<OrderSagaStateMachine, SimpleSagaState>();
            });
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider overrideProvider = overrideServices.BuildServiceProvider();
        ClientConfigurationSnapshot overrideSnapshot = overrideProvider.GetRequiredService<ClientConfigurationSnapshot>();
        Assert.HasCount(1, overrideSnapshot.Endpoints);
        Assert.AreEqual("explicit-orders", overrideSnapshot.Endpoints[0].EndpointName);
        Assert.AreEqual(12, overrideSnapshot.Endpoints[0].ConcurrencyLimit);
    }

    [TestMethod]
    public void Registration_AssemblyScanIgnoresSagaEventConsumer_AndMissingRepositoryFailsFast()
    {
        var scanServices = new ServiceCollection();
        scanServices.AddLogging();
        scanServices.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts => opts.ServiceAddress = new Uri("http://localhost:5000"));
            cfg.AddConsumers(typeof(SagaEventConsumer<,,>).Assembly);
            cfg.ConfigureEndpoints();
        });

        using ServiceProvider scanProvider = scanServices.BuildServiceProvider();
        ClientConfigurationSnapshot snapshot = scanProvider.GetRequiredService<ClientConfigurationSnapshot>();
        Assert.IsEmpty(snapshot.Endpoints);

        var missingRepoServices = new ServiceCollection();
        missingRepoServices.AddLogging();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            missingRepoServices.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opts => opts.ServiceAddress = new Uri("http://localhost:5000"));
                cfg.AddSagaStateMachine<SimpleStateMachine, SimpleSagaState>();
            }));
    }

    private static ServiceProvider BuildProvider<TStateMachine, TState>(
        Action<IServiceCollection>? configureServices = null,
        Action<InMemorySagaRepositoryOptions>? configureRepo = null)
        where TStateMachine : ServiceBrokerStateMachine<TState>, new()
        where TState : class, ISagaState
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opts => opts.ServiceAddress = new Uri("http://localhost:5000"));
            cfg.AddSagaStateMachine<TStateMachine, TState>().InMemoryRepository(configureRepo);
            cfg.ConfigureEndpoints();
        });
        configureServices?.Invoke(services);
        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateOnBuild = true,
            ValidateScopes = true,
        });
    }

    private Task DispatchAsync<TStateMachine, TState, TMessage>(
        ServiceProvider provider,
        TMessage message,
        CancellationToken cancellationToken = default)
        where TStateMachine : ServiceBrokerStateMachine<TState>
        where TState : class, ISagaState
        where TMessage : class
    {
        CancellationToken token = cancellationToken.CanBeCanceled ? cancellationToken : TestContext.CancellationToken;
        var ctx = new FakeConsumeContext<TMessage>(message, token);
        return DispatchContextAsync<TStateMachine, TState, TMessage>(provider, ctx);
    }

    private static async Task DispatchContextAsync<TStateMachine, TState, TMessage>(
        ServiceProvider provider,
        ConsumeContext<TMessage> consumeContext)
        where TStateMachine : ServiceBrokerStateMachine<TState>
        where TState : class, ISagaState
        where TMessage : class
    {
        using IServiceScope scope = provider.CreateScope();
        SagaMessageDispatcher<TStateMachine, TState> dispatcher =
            scope.ServiceProvider.GetRequiredService<SagaMessageDispatcher<TStateMachine, TState>>();
        await dispatcher.DispatchAsync(consumeContext, scope.ServiceProvider, consumeContext.CancellationToken);
    }

    private async Task<TState?> FindByIdAsync<TState>(ServiceProvider provider, Guid correlationId)
        where TState : class, ISagaState
    {
        using IServiceScope scope = provider.CreateScope();
        ISagaQueryRepository<TState> queryRepo = scope.ServiceProvider.GetRequiredService<ISagaQueryRepository<TState>>();
        return await queryRepo.FindByIdAsync(correlationId, TestContext.CancellationToken);
    }

    private sealed record StartEvent(Guid Id);
    private sealed record SelfEvent(Guid Id);
    private sealed record CompleteEvent(Guid Id);
    private sealed record InstantFinishEvent(Guid Id);
    private sealed record BranchAEvent(Guid Id);
    private sealed record BranchBEvent(Guid Id);
    private sealed record FailEvent(Guid Id, string Kind);
    private sealed record FaultMissingEvent(Guid Id);
    private sealed record DiscardMissingEvent(Guid Id);
    private sealed record ExecuteMissingEvent(Guid Id);
    private sealed record IgnoredInActiveEvent(Guid Id);
    private sealed record ExternalStartEvent(Guid Id, string ExternalKey);
    private sealed record ExternalUpdateEvent(string? ExternalKey);
    private sealed record RescheduleEvent(Guid Id);
    private sealed record CancelTimerEvent(Guid Id);
    private sealed record DefaultTimeoutMessage(Guid Id);
    private sealed record PublishTimeoutMessage(Guid Id);
    private sealed record CustomEndpointTimeoutMessage(Guid Id);
    private sealed record IncrementEvent(Guid Id);
    private sealed record BarrierEvent(Guid Id, TaskCompletionSource Mine, TaskCompletionSource Other);
    private sealed record MutateAndThrowEvent(Guid Id);
    private sealed record PipelineStartEvent(Guid Id, int Amount, string Tier);
    private sealed record AckResponse(string Status);

    private sealed class SimpleSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
    }

    private sealed class LifecycleState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public List<string> Log { get; set; } = [];
    }

    private sealed class CompositeSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public int Flags { get; set; }
        public int CompositeFireCount { get; set; }
    }

    private sealed class PipelineSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public List<string> Trace { get; set; } = [];
    }

    private sealed class ExternalKeySagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public string? ExternalKey { get; set; }
        public int UpdateCount { get; set; }
    }

    private sealed class ScheduledSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public Guid? DefaultTimeoutTokenId { get; set; }
        public Guid? PublishTimeoutTokenId { get; set; }
        public Guid? CustomTimeoutTokenId { get; set; }
    }

    private sealed class CounterSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public int Count { get; set; }
    }

    private sealed class SimpleStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;

        public SimpleStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Initially(When(Started).TransitionTo(Active));
        }
    }

    private sealed class OrderSagaStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<CompleteEvent> Completed { get; private set; } = null!;

        public OrderSagaStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Completed, x => x.CorrelateById(c => c.Message.Id));
            Initially(When(Started).TransitionTo(Active));
            During(Active, When(Completed).Finalize());
        }
    }

    private sealed class OrderSagaDefinition : SagaDefinition<SimpleSagaState>
    {
        public static int ConfigureSagaCallCount { get; private set; }

        public OrderSagaDefinition()
        {
            ConfigureSagaCallCount = 0;
            EndpointName = "custom-orders";
            ConcurrentMessageLimit = 6;
        }

        protected override void ConfigureSaga(IReceiveEndpointConfigurator endpointConfigurator) =>
            ConfigureSagaCallCount++;
    }

    private sealed class LifecycleStateMachine : ServiceBrokerStateMachine<LifecycleState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<SelfEvent> Self { get; private set; } = null!;
        public SagaEvent<CompleteEvent> Completed { get; private set; } = null!;

        public LifecycleStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Self, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Completed, x => x.CorrelateById(c => c.Message.Id));

            WhenLeave(Initial, b => b.Then(c => c.Saga.Log.Add("Leave:Initial")));
            WhenLeave(Active, b => b.Then(c => c.Saga.Log.Add("Leave:Active")));
            WhenLeaveAny(b => b.Then(c => c.Saga.Log.Add($"LeaveAny:{c.Saga.CurrentState}")));
            WhenEnter(Active, b => b.Then(c => c.Saga.Log.Add("Enter:Active")));
            WhenEnter(Final, b => b.Then(c => c.Saga.Log.Add("Enter:Final")));
            WhenEnterAny(b => b.Then(c => c.Saga.Log.Add($"EnterAny:{c.Saga.CurrentState}")));
            Finally(b => b.Then(c => c.Saga.Log.Add("Finally")));

            Initially(When(Started).TransitionTo(Active));
            During(Active,
                When(Self).Then(c => c.Saga.Log.Add("Self")).TransitionTo(Active),
                When(Completed).Finalize());
        }
    }

    private sealed class LoopingStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState A { get; private set; } = null!;
        public SagaState B { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;

        public LoopingStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            WhenEnter(A, b => b.TransitionTo(B));
            WhenEnter(B, b => b.TransitionTo(A));
            Initially(When(Started).TransitionTo(A));
        }
    }

    private sealed class DeleteOnFinalizeStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<CompleteEvent> Completed { get; private set; } = null!;
        public SagaEvent<InstantFinishEvent> InstantFinish { get; private set; } = null!;

        public DeleteOnFinalizeStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Completed, x => x.CorrelateById(c => c.Message.Id));
            Event(() => InstantFinish, x => x.CorrelateById(c => c.Message.Id));

            Initially(
                When(Started).TransitionTo(Active),
                When(InstantFinish).Finalize());
            During(Active, When(Completed).Finalize());
            SetCompletedWhenFinalized();
        }
    }

    private sealed class CustomCompletedStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaState Done { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<CompleteEvent> Completed { get; private set; } = null!;

        public CustomCompletedStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Completed, x => x.CorrelateById(c => c.Message.Id));

            Initially(When(Started).TransitionTo(Active));
            During(Active, When(Completed).TransitionTo(Done));
            SetCompleted(s => s.CurrentState == "Done");
        }
    }

    private sealed class CompositeForkJoinStateMachine : ServiceBrokerStateMachine<CompositeSagaState>
    {
        public SagaState Waiting { get; private set; } = null!;
        public SagaState Ready { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<BranchAEvent> BranchA { get; private set; } = null!;
        public SagaEvent<BranchBEvent> BranchB { get; private set; } = null!;
        public SagaEvent BothDone { get; private set; } = null!;

        public CompositeForkJoinStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => BranchA, x => x.CorrelateById(c => c.Message.Id));
            Event(() => BranchB, x => x.CorrelateById(c => c.Message.Id));
            CompositeEvent(() => BothDone, x => x.Flags, BranchA, BranchB);

            Initially(When(Started).TransitionTo(Waiting));
            During(Waiting, When(BothDone).Then(c => c.Saga.CompositeFireCount++).TransitionTo(Ready));
            During(Ready, Ignore(BranchA), Ignore(BranchB));
        }
    }

    private sealed class CompositeInitialStateMachine : ServiceBrokerStateMachine<CompositeSagaState>
    {
        public SagaState Ready { get; private set; } = null!;
        public SagaEvent<BranchAEvent> BranchA { get; private set; } = null!;
        public SagaEvent<BranchBEvent> BranchB { get; private set; } = null!;
        public SagaEvent BothDone { get; private set; } = null!;

        public CompositeInitialStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => BranchA, x => x.CorrelateById(c => c.Message.Id));
            Event(() => BranchB, x => x.CorrelateById(c => c.Message.Id));
            CompositeEvent(() => BothDone, x => x.Flags, CompositeEventOptions.IncludeInitial, BranchA, BranchB);

            Initially(When(BothDone).Then(c => c.Saga.CompositeFireCount++).TransitionTo(Ready));
        }
    }

    private sealed class TagSagaActivity : ISagaActivity<PipelineSagaState>
    {
        public Task ExecuteAsync(BehaviorContext<PipelineSagaState> context, CancellationToken cancellationToken = default)
        {
            context.Saga.Trace.Add("untyped-activity");
            return Task.CompletedTask;
        }
    }

    private sealed class RecordMessageActivity : ISagaActivity<PipelineSagaState, PipelineStartEvent>
    {
        public Task ExecuteAsync(BehaviorContext<PipelineSagaState, PipelineStartEvent> context, CancellationToken cancellationToken = default)
        {
            context.Saga.Trace.Add($"typed-activity:{context.Message.Tier}");
            return Task.CompletedTask;
        }
    }

    private sealed class PipelineStateMachine : ServiceBrokerStateMachine<PipelineSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<PipelineStartEvent> Started { get; private set; } = null!;

        public PipelineStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));

            WhenEnter(Active, b => b.Activity<TagSagaActivity>());

            Initially(
                When(Started)
                    .If(c => c.Message.Amount > 100, b => b.Then(c => c.Saga.Trace.Add("if-high")))
                    .IfElseAsync(
                        c => Task.FromResult(c.Message.Amount > 100),
                        b => b.Then(c => c.Saga.Trace.Add("if-else-async-high")),
                        b => b.Then(c => c.Saga.Trace.Add("if-else-async-low")))
                    .Switch(c => c.Message.Tier, sw => sw
                        .WhenCase("gold", b => b.Then(c => c.Saga.Trace.Add("switch-gold")))
                        .DefaultCase(b => b.Then(c => c.Saga.Trace.Add("switch-other"))))
                    .Activity<RecordMessageActivity>()
                    .RespondAsync(c => Task.FromResult(new AckResponse($"ack-{c.Message.Tier}")))
                    .TransitionTo(Active));
        }
    }

    private sealed class CatchStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaState Recovered { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<FailEvent> Failed { get; private set; } = null!;

        public CatchStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Failed, x => x.CorrelateById(c => c.Message.Id));

            Initially(When(Started).TransitionTo(Active));
            During(Active,
                When(Failed)
                    .Then(c =>
                    {
                        if (c.Message.Kind == "domain")
                        {
                            throw new InvalidOperationException("boom");
                        }

                        if (c.Message.Kind == "concurrency")
                        {
                            throw new SagaConcurrencyException("conflict");
                        }

                        if (c.Message.Kind == "cancel")
                        {
                            throw new OperationCanceledException(c.CancellationToken);
                        }
                    })
                    .Catch<Exception>(ex => ex.TransitionTo(Recovered)));
        }
    }

    private sealed class PolicyStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<FaultMissingEvent> FaultMissing { get; private set; } = null!;
        public SagaEvent<DiscardMissingEvent> DiscardMissing { get; private set; } = null!;
        public SagaEvent<ExecuteMissingEvent> ExecuteMissing { get; private set; } = null!;
        public SagaEvent<IgnoredInActiveEvent> IgnoredInActive { get; private set; } = null!;

        public PolicyStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => FaultMissing, x => x.CorrelateById(c => c.Message.Id));
            Event(() => DiscardMissing, x => x.CorrelateById(c => c.Message.Id).OnMissingInstance(m => m.Discard()));
            Event(() => ExecuteMissing, x => x.CorrelateById(c => c.Message.Id).OnMissingInstance(m =>
                m.ExecuteAsync(ctx => ctx.RespondAsync(new AckResponse("missing-handled"), ctx.CancellationToken))));
            Event(() => IgnoredInActive, x => x.CorrelateById(c => c.Message.Id));

            Initially(When(Started).TransitionTo(Active));
            During(Active, Ignore(IgnoredInActive));
        }
    }

    private sealed class IgnoreUnhandledStateMachine : ServiceBrokerStateMachine<SimpleSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<CompleteEvent> Completed { get; private set; } = null!;

        public IgnoreUnhandledStateMachine()
        {
            InstanceState(x => x.CurrentState);
            OnUnhandledEvent(UnhandledEventBehavior.Ignore);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Completed, x => x.CorrelateById(c => c.Message.Id));
            Initially(When(Started).TransitionTo(Active));
        }
    }

    private sealed class CorrelationStateMachine : ServiceBrokerStateMachine<ExternalKeySagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<ExternalStartEvent> ExternalStarted { get; private set; } = null!;
        public SagaEvent<ExternalUpdateEvent> ExternalUpdated { get; private set; } = null!;

        public CorrelationStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => ExternalStarted, x => x
                .CorrelateBy(s => s.ExternalKey, c => c.Message.ExternalKey)
                .SelectId(c => c.Message.Id));
            Event(() => ExternalUpdated, x => x
                .CorrelateBy(s => s.ExternalKey, c => c.Message.ExternalKey)
                .OnMissingInstance(m => m.Discard()));

            Initially(
                When(Started).TransitionTo(Active),
                When(ExternalStarted)
                    .Then(c => c.Saga.ExternalKey = c.Message.ExternalKey)
                    .TransitionTo(Active));
            During(Active, When(ExternalUpdated).Then(c => c.Saga.UpdateCount++));
        }
    }

    private sealed class SchedulingStateMachine : ServiceBrokerStateMachine<ScheduledSagaState>
    {
        public SagaState Waiting { get; private set; } = null!;
        public SagaState TimedOut { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<RescheduleEvent> Rescheduled { get; private set; } = null!;
        public SagaEvent<CancelTimerEvent> Cancelled { get; private set; } = null!;
        public SagaSchedule<ScheduledSagaState, DefaultTimeoutMessage> DefaultTimeout { get; private set; } = null!;
        public SagaSchedule<ScheduledSagaState, PublishTimeoutMessage> PublishTimeout { get; private set; } = null!;
        public SagaSchedule<ScheduledSagaState, CustomEndpointTimeoutMessage> CustomTimeout { get; private set; } = null!;

        public SchedulingStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Rescheduled, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Cancelled, x => x.CorrelateById(c => c.Message.Id));

            Schedule(() => DefaultTimeout, x => x.DefaultTimeoutTokenId, s => s.Delay = TimeSpan.FromMinutes(5));
            Schedule(() => PublishTimeout, x => x.PublishTimeoutTokenId, s =>
            {
                s.Delay = TimeSpan.FromMinutes(10);
                s.UsePublish = true;
            });
            Schedule(() => CustomTimeout, x => x.CustomTimeoutTokenId, s =>
            {
                s.Delay = TimeSpan.FromMinutes(15);
                s.DestinationEndpoint = "custom-timeout-q";
            });

            Initially(
                When(Started)
                    .Schedule(DefaultTimeout, c => new DefaultTimeoutMessage(c.Saga.CorrelationId))
                    .Schedule(PublishTimeout, c => new PublishTimeoutMessage(c.Saga.CorrelationId))
                    .Schedule(CustomTimeout, c => new CustomEndpointTimeoutMessage(c.Saga.CorrelationId))
                    .TransitionTo(Waiting));

            During(Waiting,
                When(Rescheduled)
                    .Schedule(DefaultTimeout, c => new DefaultTimeoutMessage(c.Saga.CorrelationId)),
                When(Cancelled)
                    .Unschedule(DefaultTimeout),
                When(DefaultTimeout.Received)
                    .TransitionTo(TimedOut));
        }
    }

    private sealed class ConcurrencyStateMachine : ServiceBrokerStateMachine<CounterSagaState>
    {
        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartEvent> Started { get; private set; } = null!;
        public SagaEvent<IncrementEvent> Incremented { get; private set; } = null!;
        public SagaEvent<BarrierEvent> Barrier { get; private set; } = null!;
        public SagaEvent<MutateAndThrowEvent> MutateAndThrow { get; private set; } = null!;

        public ConcurrencyStateMachine()
        {
            InstanceState(x => x.CurrentState);
            Event(() => Started, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Incremented, x => x.CorrelateById(c => c.Message.Id));
            Event(() => Barrier, x => x.CorrelateById(c => c.Message.Id));
            Event(() => MutateAndThrow, x => x.CorrelateById(c => c.Message.Id));

            Initially(When(Started).TransitionTo(Active));
            During(Active,
                When(Incremented).ThenAsync(async c =>
                {
                    int current = c.Saga.Count;
                    await Task.Yield();
                    c.Saga.Count = current + 1;
                }),
                When(Barrier).ThenAsync(async c =>
                {
                    c.Message.Mine.TrySetResult();
                    await c.Message.Other.Task.WaitAsync(TimeSpan.FromSeconds(5), c.CancellationToken);
                }),
                When(MutateAndThrow).Then(c =>
                {
                    c.Saga.Count = 999;
                    throw new InvalidOperationException("forced rollback");
                }));
        }
    }

    private sealed class VerifyingObserver(ISagaQueryRepository<CounterSagaState> queryRepo, List<string> events)
        : ISagaObserver<CounterSagaState>
    {
        public async Task OnCreatedAsync(CounterSagaState instance, string machineName, string eventName, CancellationToken cancellationToken = default)
        {
            CounterSagaState? persisted = await queryRepo.FindByIdAsync(instance.CorrelationId, cancellationToken);
            events.Add(persisted is not null ? $"created:persisted-v{persisted.Version}" : "created:missing");
        }

        public async Task OnTransitionedAsync(CounterSagaState instance, string machineName, string eventName, string fromState, string toState, CancellationToken cancellationToken = default)
        {
            CounterSagaState? persisted = await queryRepo.FindByIdAsync(instance.CorrelationId, cancellationToken);
            events.Add($"transitioned:{fromState}->{toState}:persisted-v{persisted?.Version ?? -1}");
        }

        public async Task OnUpdatedAsync(CounterSagaState instance, string machineName, string eventName, CancellationToken cancellationToken = default)
        {
            CounterSagaState? persisted = await queryRepo.FindByIdAsync(instance.CorrelationId, cancellationToken);
            events.Add($"updated:count={persisted?.Count ?? -1}");
        }
    }

    private sealed class FakeConsumeOutgoingScope : IBrokerConsumeOutgoingScope
    {
        public IBrokerOutgoingSink? CurrentSink { get; set; }
        public ConsumeContext? CurrentConsumeContext => null;
        public string? CurrentEndpointName { get; set; }
        public int ClearBufferedOutgoingCalls { get; private set; }
        public IDisposable PushSink(IBrokerOutgoingSink sink) => NoOpDisposable.Instance;
        public void ClearBufferedOutgoing() => ClearBufferedOutgoingCalls++;

        public sealed class NoOpOutgoingSink : IBrokerOutgoingSink
        {
            public static readonly NoOpOutgoingSink Instance = new();
            public ValueTask CaptureAsync(PreparedOutgoingEnvelope envelope, CancellationToken cancellationToken = default) =>
                ValueTask.CompletedTask;
            public bool TryRemoveScheduled(Guid tokenId) => false;
        }

        private sealed class NoOpDisposable : IDisposable
        {
            public static readonly NoOpDisposable Instance = new();
            public void Dispose()
            {
            }
        }
    }

    private sealed record FakeScheduledSend(
        string EndpointName,
        Guid TokenId,
        Guid? ScheduleTokenId,
        Guid? CorrelationId,
        string? PartitionKey,
        Dictionary<string, string> Headers);

    private sealed class FakeMessageScheduler : IMessageScheduler
    {
        public List<Guid> CancelledTokens { get; } = [];

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            var ctx = new SendContext<TMessage>(message);
            configure?.Invoke(ctx);
            Guid token = ctx.ScheduleTokenId ?? Guid.CreateVersion7();
            return Task.FromResult(new ScheduledMessageHandle(token, ctx.MessageId, scheduledEnqueueTime));
        }

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            ScheduleSendAsync(endpointName, DateTimeOffset.UtcNow.Add(delay), message, configure, cancellationToken);

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            var ctx = new PublishContext<TMessage>(message);
            configure?.Invoke(ctx);
            Guid token = ctx.ScheduleTokenId ?? Guid.CreateVersion7();
            return Task.FromResult(new ScheduledMessageHandle(token, ctx.MessageId, scheduledEnqueueTime));
        }

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(TimeSpan delay, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            SchedulePublishAsync(DateTimeOffset.UtcNow.Add(delay), message, configure, cancellationToken);

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default)
        {
            CancelledTokens.Add(tokenId);
            return Task.FromResult(true);
        }
    }

    private sealed class CapturingLoggerProvider(List<int> eventIds) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => new CapturingLogger(eventIds);
        public void Dispose()
        {
        }

        private sealed class CapturingLogger(List<int> ids) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                ids.Add(eventId.Id);
        }
    }

    private sealed class FakeConsumeContext<TMessage>(TMessage message, CancellationToken cancellationToken)
        : ConsumeContext<TMessage>
        where TMessage : class
    {
        public TMessage Message { get; } = message;
        public Guid MessageId { get; } = Guid.CreateVersion7();
        public string MessageType => typeof(TMessage).FullName ?? typeof(TMessage).Name;
        public IReadOnlyList<string> MessageTypes => [MessageType];
        public int SchemaVersion => 1;
        public Guid? CorrelationId { get; init; }
        public Guid? CausationId { get; }
        public Guid? ConversationId { get; }
        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;
        public DateTimeOffset? ExpiresAt => null;
        public string SourceService => "unit-test";
        public string DestinationService => "orders-host";
        public string? ResponseService => "reply";
        public Dictionary<string, string> Headers { get; } = new(StringComparer.OrdinalIgnoreCase);
        IReadOnlyDictionary<string, string> ConsumeContext.Headers => Headers;
        public CancellationToken CancellationToken { get; } = cancellationToken;
        public ServiceBrokerReceiveInfo BrokerInfo { get; } = new(
            "d-1",
            Guid.NewGuid(),
            Guid.NewGuid(),
            1,
            "orders-host",
            "default",
            0,
            0,
            DateTimeOffset.UtcNow.AddMinutes(5));

        public List<object> Responses { get; } = [];
        public List<FakeScheduledSend> ScheduledSends { get; } = [];
        public List<object> ScheduledPublishes { get; } = [];
        public List<Guid> CancelledTokens { get; } = [];

        public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default) where TResponse : class
        {
            Responses.Add(response);
            return Task.CompletedTask;
        }

        public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default) where TResponse : class
        {
            var ctx = new SendContext<TResponse>(response);
            configure(ctx);
            Responses.Add(response);
            return Task.CompletedTask;
        }

        public Task PublishAsync<TOut>(TOut message, CancellationToken cancellationToken = default) where TOut : class => Task.CompletedTask;
        public Task PublishAsync<TOut>(TOut message, Action<PublishContext<TOut>> configure, CancellationToken cancellationToken = default) where TOut : class => Task.CompletedTask;
        public Task PublishBatchAsync<TOut>(IEnumerable<TOut> messages, Action<PublishContext<TOut>>? configure = null, CancellationToken cancellationToken = default) where TOut : class => Task.CompletedTask;
        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TOut>(string endpointName, DateTimeOffset scheduledEnqueueTime, TOut message, Action<SendContext<TOut>>? configure = null, CancellationToken cancellationToken = default) where TOut : class
        {
            var ctx = new SendContext<TOut>(message);
            configure?.Invoke(ctx);
            Guid token = ctx.ScheduleTokenId ?? Guid.CreateVersion7();
            ScheduledSends.Add(new FakeScheduledSend(
                endpointName,
                token,
                ctx.ScheduleTokenId,
                ctx.CorrelationId,
                ctx.PartitionKey,
                new Dictionary<string, string>(ctx.Headers, StringComparer.OrdinalIgnoreCase)));
            return Task.FromResult(new ScheduledMessageHandle(token, ctx.MessageId, scheduledEnqueueTime));
        }

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TOut>(string endpointName, TimeSpan delay, TOut message, Action<SendContext<TOut>>? configure = null, CancellationToken cancellationToken = default) where TOut : class =>
            ScheduleSendAsync(endpointName, DateTimeOffset.UtcNow.Add(delay), message, configure, cancellationToken);

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TOut>(DateTimeOffset scheduledEnqueueTime, TOut message, Action<PublishContext<TOut>>? configure = null, CancellationToken cancellationToken = default) where TOut : class
        {
            var ctx = new PublishContext<TOut>(message);
            configure?.Invoke(ctx);
            Guid token = ctx.ScheduleTokenId ?? Guid.CreateVersion7();
            ScheduledPublishes.Add(message);
            return Task.FromResult(new ScheduledMessageHandle(token, ctx.MessageId, scheduledEnqueueTime));
        }

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TOut>(TimeSpan delay, TOut message, Action<PublishContext<TOut>>? configure = null, CancellationToken cancellationToken = default) where TOut : class =>
            SchedulePublishAsync(DateTimeOffset.UtcNow.Add(delay), message, configure, cancellationToken);

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default)
        {
            CancelledTokens.Add(tokenId);
            return Task.FromResult(true);
        }
    }
}
