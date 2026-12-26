using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas.Activities;
using ServiceBroker.Net.Sagas.Configuration;
using ServiceBroker.Net.Sagas.Diagnostics;
using ServiceBroker.Net.Sagas.Exceptions;
using ServiceBroker.Net.Sagas.Persistence;

namespace ServiceBroker.Net.Sagas.Runtime;

/// <summary>
/// Stateless singleton runtime dispatcher executing compiled <see cref="SagaStateMachineGraph{TState}"/>
/// behavior, lifecycle hooks, composite events, scheduling, stale-timeout verification, observability,
/// and post-commit <see cref="ISagaObserver{TState}"/> notifications.
/// </summary>
/// <typeparam name="TStateMachine">The concrete state machine type.</typeparam>
/// <typeparam name="TState">The saga state type.</typeparam>
internal sealed class SagaMessageDispatcher<TStateMachine, TState>
    where TStateMachine : ServiceBrokerStateMachine<TState>
    where TState : class, ISagaState
{
    private readonly SagaStateMachineGraph<TState> _graph;
    private readonly ILogger _logger;
    private readonly string _defaultEndpointName;

    public SagaMessageDispatcher(
        SagaStateMachineGraph<TState> graph,
        ILogger<SagaMessageDispatcher<TStateMachine, TState>>? logger = null,
        string? defaultEndpointName = null)
    {
        _graph = graph ?? throw new ArgumentNullException(nameof(graph));
        _logger = logger ?? NullLogger<SagaMessageDispatcher<TStateMachine, TState>>.Instance;
        _defaultEndpointName = string.IsNullOrWhiteSpace(defaultEndpointName)
            ? SagaEndpointNameFormatter.FormatEndpointName(_graph.StateMachineType)
            : defaultEndpointName;
    }

    public async Task DispatchAsync<TMessage>(
        ConsumeContext<TMessage> consumeContext,
        IServiceProvider scopedServices,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(consumeContext);
        ArgumentNullException.ThrowIfNull(scopedServices);

        if (!_graph.EventsByMessageType.TryGetValue(typeof(TMessage), out SagaEvent? sagaEvent)
            || !_graph.CorrelationsByEventName.TryGetValue(sagaEvent.Name, out ICompiledEventCorrelation? rawCorrelation)
            || rawCorrelation is not CompiledEventCorrelation<TState, TMessage> correlation)
        {
            throw new ServiceBrokerConfigurationException(
                $"State machine '{_graph.MachineName}' has no compiled event correlation for message type '{typeof(TMessage).FullName}'.");
        }

        string eventName = correlation.Event.Name;
        long startTimestamp = Stopwatch.GetTimestamp();
        string outcome = "completed";
        Guid? correlationId = consumeContext.CorrelationId;

        using Activity? activity = ServiceBrokerSagaDiagnostics.StartSagaActivity(
            _graph.MachineName,
            eventName,
            correlationId);

        try
        {
            var plan = new SagaCorrelationPlan<TState, TMessage>
            {
                MachineName = _graph.MachineName,
                EventName = eventName,
                UsesCorrelationId = correlation.UsesCorrelationId,
                CorrelationIdSelector = correlation.CorrelationIdSelector,
                PredicateFactory = correlation.PredicateFactory,
                InMemoryPredicate = correlation.InMemoryPredicate,
                SelectId = correlation.SelectId,
                SagaFactory = correlation.SagaFactory,
                InitialStateName = _graph.InitialState.Name,
                SetCurrentState = _graph.SetCurrentState,
                InsertOnInitial = correlation.InsertOnInitial,
                CanCreateInstance = correlation.InsertOnInitial && CanEventCreateSaga(eventName),
            };

            ISagaRepository<TState> repository = scopedServices.GetRequiredService<ISagaRepository<TState>>();
            IBrokerConsumeOutgoingScope? outgoingScope = scopedServices.GetService<IBrokerConsumeOutgoingScope>();

            TState? capturedInstance = null;
            List<(string FromState, string ToState)>? capturedTransitions = null;
            (Guid TokenId, Guid SagaId)? staleScheduleInfo = null;
            string? unhandledState = null;

            SagaExecutionResult result = await repository.SendAsync(
                plan,
                consumeContext,
                async (instanceContext, ct) =>
                {
                    capturedInstance = instanceContext.Instance;
                    correlationId = instanceContext.Instance.CorrelationId;
                    staleScheduleInfo = null;
                    unhandledState = null;
                    capturedTransitions = [];

                    var host = new SagaExecutionHost(this, outgoingScope, capturedTransitions);
                    return await ExecuteBehaviorAsync(
                        correlation,
                        instanceContext,
                        host,
                        info => staleScheduleInfo = info,
                        state => unhandledState = state,
                        ct).ConfigureAwait(false);
                },
                cancellationToken).ConfigureAwait(false);

            if (result.CorrelationId is { } resolvedId && resolvedId != Guid.Empty)
            {
                correlationId = resolvedId;
            }

            if (!result.Found)
            {
                outcome = await HandleMissingInstanceAsync(
                    correlation,
                    consumeContext,
                    correlationId,
                    activity).ConfigureAwait(false);
                return;
            }

            if (result.IsStaleSchedule)
            {
                outcome = "stale_schedule";
                if (staleScheduleInfo is { } stale)
                {
                    SagaRuntimeLog.LogStaleScheduleIgnored(
                        _logger,
                        _graph.MachineName,
                        eventName,
                        stale.SagaId,
                        stale.TokenId);
                }

                ServiceBrokerSagaMetrics.RecordStaleScheduleIgnored(_graph.MachineName, eventName);
                ServiceBrokerSagaDiagnostics.SetOutcome(activity, result.FromState, result.ToState, outcome);
                return;
            }

            if (result.WasIgnored)
            {
                if (unhandledState is not null && correlationId is { } unhandledId)
                {
                    outcome = "unhandled_ignored";
                    SagaRuntimeLog.LogUnhandledEvent(
                        _logger,
                        _graph.MachineName,
                        eventName,
                        unhandledId,
                        unhandledState,
                        nameof(UnhandledEventBehavior.Ignore));
                    ServiceBrokerSagaMetrics.RecordUnhandledEvent(_graph.MachineName, unhandledState, eventName);
                }
                else
                {
                    outcome = "ignored";
                }

                ServiceBrokerSagaDiagnostics.SetOutcome(activity, result.FromState, result.ToState, outcome);
                return;
            }

            // Emit deferred logs, metrics, and observer notifications strictly after repository commit.
            if (result.WasCreated && correlationId is { } createdId)
            {
                SagaRuntimeLog.LogSagaCreated(_logger, _graph.MachineName, eventName, createdId);
                ServiceBrokerSagaMetrics.RecordStarted(_graph.MachineName, eventName);
            }

            if (capturedTransitions is { Count: > 0 } && correlationId is { } transitionId)
            {
                for (int i = 0; i < capturedTransitions.Count; i++)
                {
                    (string fromState, string toState) = capturedTransitions[i];
                    SagaRuntimeLog.LogSagaTransitioned(_logger, _graph.MachineName, eventName, transitionId, fromState, toState);
                    ServiceBrokerSagaMetrics.RecordTransition(_graph.MachineName, eventName, fromState, toState);
                }
            }

            if (result.IsFinalized && correlationId is { } finalizedId)
            {
                SagaRuntimeLog.LogSagaFinalized(_logger, _graph.MachineName, finalizedId, result.ShouldDelete);
                ServiceBrokerSagaMetrics.RecordFinalized(_graph.MachineName);
            }

            outcome = result.IsFinalized
                ? "finalized"
                : capturedTransitions is { Count: > 0 }
                    ? "transitioned"
                    : result.WasCreated
                        ? "created"
                        : "updated";

            ServiceBrokerSagaDiagnostics.SetOutcome(activity, result.FromState, result.ToState, outcome);

            if (capturedInstance is not null)
            {
                await NotifyObserversAsync(
                    scopedServices,
                    capturedInstance,
                    eventName,
                    result,
                    capturedTransitions,
                    cancellationToken).ConfigureAwait(false);
            }
        }
        catch (SagaConcurrencyException ex)
        {
            outcome = "concurrency_conflict";
            ServiceBrokerSagaMetrics.RecordConcurrencyConflict(_graph.MachineName);
            SagaRuntimeLog.LogConcurrencyConflict(_logger, _graph.MachineName, correlationId, ex.MaxConcurrencyRetries, ex.MaxConcurrencyRetries);
            ServiceBrokerSagaDiagnostics.SetOutcome(activity, null, null, outcome);
            ServiceBrokerSagaDiagnostics.RecordException(activity, ex);
            throw;
        }
        catch (Exception ex)
        {
            outcome = "faulted";
            ServiceBrokerSagaDiagnostics.SetOutcome(activity, null, null, outcome);
            ServiceBrokerSagaDiagnostics.RecordException(activity, ex);
            throw;
        }
        finally
        {
            double durationMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
            ServiceBrokerSagaMetrics.RecordDuration(_graph.MachineName, eventName, outcome, durationMs);
        }
    }

    private async Task<SagaExecutionResult> ExecuteBehaviorAsync<TMessage>(
        CompiledEventCorrelation<TState, TMessage> correlation,
        SagaInstanceContext<TState, TMessage> instanceContext,
        SagaExecutionHost host,
        Action<(Guid TokenId, Guid SagaId)> recordStaleSchedule,
        Action<string> recordUnhandledState,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        TState saga = instanceContext.Instance;
        ConsumeContext<TMessage> consumeContext = instanceContext.ConsumeContext;
        string eventName = correlation.Event.Name;
        string fromState = _graph.GetCurrentState(saga);

        // Stale-schedule guard: when a schedule receipt carries the token header, verify it against
        // the saga's persisted token property. Headerless manual timeout messages bypass this guard.
        if (correlation.TypedEvent.ScheduleName is { } scheduleName
            && _graph.SchedulesByName.TryGetValue(scheduleName, out ICompiledSagaSchedule<TState>? schedule)
            && consumeContext.Headers.TryGetValue(SagaHeaders.ScheduleTokenId, out string? rawToken))
        {
            Guid? expectedToken = schedule.GetTokenId(saga);
            if (!Guid.TryParse(rawToken, out Guid incomingToken)
                || expectedToken is null
                || expectedToken.Value != incomingToken)
            {
                recordStaleSchedule((incomingToken, saga.CorrelationId));
                return SagaExecutionResult.StaleSchedule(fromState, saga.CorrelationId);
            }

            // Clear token before invoking activities so any reschedule inside the handler is preserved.
            schedule.SetTokenId(saga, null);
            host.HasMutated = true;
        }

        var behaviorContext = new BehaviorContext<TState, TMessage>(
            saga,
            consumeContext,
            instanceContext.ScopedServices,
            cancellationToken);

        _graph.BehaviorsByStateName.TryGetValue(fromState, out CompiledStateBehavior<TState>? stateBehavior);

        bool hasStateHandler = stateBehavior is not null
            && stateBehavior.EventHandlers.TryGetValue(eventName, out IReadOnlyList<ISagaActivityStep<TState>>? _);
        bool hasDuringAnyHandler = _graph.DuringAnyHandlers.ContainsKey(eventName);
        bool isExplicitlyIgnored = (stateBehavior?.IgnoredEvents.Contains(eventName) ?? false)
            || _graph.DuringAnyIgnoredEvents.Contains(eventName);
        bool isEligibleCompositeConstituent = IsEligibleCompositeConstituent(eventName, fromState);

        if (!hasStateHandler && !hasDuringAnyHandler && !isEligibleCompositeConstituent)
        {
            if (isExplicitlyIgnored)
            {
                return SagaExecutionResult.Ignored(fromState, saga.CorrelationId);
            }

            if (_graph.UnhandledEventBehavior == UnhandledEventBehavior.Ignore)
            {
                recordUnhandledState(fromState);
                return SagaExecutionResult.Ignored(fromState, saga.CorrelationId);
            }

            SagaRuntimeLog.LogUnhandledEvent(
                _logger,
                _graph.MachineName,
                eventName,
                saga.CorrelationId,
                fromState,
                nameof(UnhandledEventBehavior.Throw));
            ServiceBrokerSagaMetrics.RecordUnhandledEvent(_graph.MachineName, fromState, eventName);
            throw new SagaUnhandledEventException(_graph.MachineName, fromState, eventName, saga.CorrelationId);
        }

        try
        {
            if (hasStateHandler || hasDuringAnyHandler)
            {
                host.HasMutated = true;
                await ExecuteEventHandlersAsync(eventName, fromState, behaviorContext, host, cancellationToken)
                    .ConfigureAwait(false);
            }

            // Evaluate composite fork-join bitmasks after direct constituent handlers complete.
            if (isEligibleCompositeConstituent)
            {
                await EvaluateCompositeEventsAsync(eventName, fromState, behaviorContext, host, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            SagaRuntimeLog.LogActivityFailed(
                _logger,
                _graph.MachineName,
                eventName,
                saga.CorrelationId,
                _graph.GetCurrentState(saga),
                ex);
            throw;
        }

        string toState = _graph.GetCurrentState(saga);
        bool isFinalized = StringComparer.Ordinal.Equals(toState, _graph.FinalState.Name);
        bool shouldDelete =
            (_graph.CompleteWhenFinalized && isFinalized)
            || (_graph.IsCompletedPredicate?.Invoke(saga) ?? false);

        return new SagaExecutionResult
        {
            Found = true,
            ShouldPersist = host.HasMutated && !shouldDelete,
            ShouldDelete = shouldDelete,
            WasCreated = instanceContext.IsNew,
            FromState = fromState,
            ToState = toState,
            IsFinalized = isFinalized,
            CorrelationId = saga.CorrelationId,
        };
    }

    private async Task ExecuteEventHandlersAsync(
        string eventName,
        string stateName,
        BehaviorContext<TState> context,
        SagaExecutionHost host,
        CancellationToken cancellationToken)
    {
        if (_graph.BehaviorsByStateName.TryGetValue(stateName, out CompiledStateBehavior<TState>? behavior)
            && behavior.EventHandlers.TryGetValue(eventName, out IReadOnlyList<ISagaActivityStep<TState>>? stateSteps))
        {
            await ExecuteStepsAsync(stateSteps, context, host, cancellationToken).ConfigureAwait(false);
        }

        if (_graph.DuringAnyHandlers.TryGetValue(eventName, out IReadOnlyList<ISagaActivityStep<TState>>? anySteps))
        {
            await ExecuteStepsAsync(anySteps, context, host, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task EvaluateCompositeEventsAsync(
        string constituentEventName,
        string initialDispatchState,
        BehaviorContext<TState> context,
        SagaExecutionHost host,
        CancellationToken cancellationToken)
    {
        bool startedInInitial = StringComparer.Ordinal.Equals(initialDispatchState, _graph.InitialState.Name);

        for (int i = 0; i < _graph.CompositeEvents.Count; i++)
        {
            CompiledCompositeEvent<TState> composite = _graph.CompositeEvents[i];
            if (!composite.ConstituentBitMasks.TryGetValue(constituentEventName, out int mask))
            {
                continue;
            }

            if (startedInInitial && !composite.Options.HasFlag(CompositeEventOptions.IncludeInitial))
            {
                continue;
            }

            int before = composite.GetFlags(context.Saga);
            int after = before | mask;
            if (after != before)
            {
                composite.SetFlags(context.Saga, after);
                host.HasMutated = true;
            }

            bool wasComplete = (before & composite.AllBitsMask) == composite.AllBitsMask;
            bool isComplete = (after & composite.AllBitsMask) == composite.AllBitsMask;
            if (!wasComplete && isComplete)
            {
                string currentState = _graph.GetCurrentState(context.Saga);
                await ExecuteEventHandlersAsync(
                    composite.CompositeEvent.Name,
                    currentState,
                    context,
                    host,
                    cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task<string> HandleMissingInstanceAsync<TMessage>(
        CompiledEventCorrelation<TState, TMessage> correlation,
        ConsumeContext<TMessage> consumeContext,
        Guid? correlationId,
        Activity? activity)
        where TMessage : class
    {
        string policyName = correlation.MissingInstancePolicy.ToString();
        SagaRuntimeLog.LogInstanceNotFound(
            _logger,
            _graph.MachineName,
            correlation.Event.Name,
            correlationId,
            policyName);

        switch (correlation.MissingInstancePolicy)
        {
            case MissingInstancePolicy.Discard:
                ServiceBrokerSagaDiagnostics.SetOutcome(activity, null, null, "missing_discarded");
                return "missing_discarded";

            case MissingInstancePolicy.Execute:
                if (correlation.MissingInstanceHandler is not null)
                {
                    await correlation.MissingInstanceHandler(consumeContext).ConfigureAwait(false);
                }

                ServiceBrokerSagaDiagnostics.SetOutcome(activity, null, null, "missing_executed");
                return "missing_executed";

            case MissingInstancePolicy.Fault:
            default:
                ServiceBrokerSagaDiagnostics.SetOutcome(activity, null, null, "missing_faulted");
                throw new SagaNotFoundException(_graph.MachineName, correlation.Event.Name, correlationId);
        }
    }

    private async Task NotifyObserversAsync(
        IServiceProvider scopedServices,
        TState instance,
        string eventName,
        SagaExecutionResult result,
        List<(string FromState, string ToState)>? transitions,
        CancellationToken cancellationToken)
    {
        IEnumerable<ISagaObserver<TState>> observers = scopedServices.GetServices<ISagaObserver<TState>>();
        foreach (ISagaObserver<TState> observer in observers)
        {
            if (result.WasCreated)
            {
                await observer.OnCreatedAsync(instance, _graph.MachineName, eventName, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (transitions is { Count: > 0 })
            {
                for (int i = 0; i < transitions.Count; i++)
                {
                    (string fromState, string toState) = transitions[i];
                    await observer.OnTransitionedAsync(instance, _graph.MachineName, eventName, fromState, toState, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            else if (result.ShouldPersist && !result.WasCreated && !result.ShouldDelete)
            {
                await observer.OnUpdatedAsync(instance, _graph.MachineName, eventName, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (result.IsFinalized)
            {
                await observer.OnFinalizedAsync(instance, _graph.MachineName, eventName, result.ShouldDelete, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
    }

    private bool CanEventCreateSaga(string eventName)
    {
        if (_graph.BehaviorsByStateName.TryGetValue(_graph.InitialState.Name, out CompiledStateBehavior<TState>? initial)
            && initial.EventHandlers.ContainsKey(eventName))
        {
            return true;
        }

        for (int i = 0; i < _graph.CompositeEvents.Count; i++)
        {
            CompiledCompositeEvent<TState> composite = _graph.CompositeEvents[i];
            if (composite.Options.HasFlag(CompositeEventOptions.IncludeInitial)
                && composite.ConstituentBitMasks.ContainsKey(eventName))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsEligibleCompositeConstituent(string eventName, string currentStateName)
    {
        bool inInitial = StringComparer.Ordinal.Equals(currentStateName, _graph.InitialState.Name);
        for (int i = 0; i < _graph.CompositeEvents.Count; i++)
        {
            CompiledCompositeEvent<TState> composite = _graph.CompositeEvents[i];
            if (!composite.ConstituentBitMasks.ContainsKey(eventName))
            {
                continue;
            }

            if (!inInitial || composite.Options.HasFlag(CompositeEventOptions.IncludeInitial))
            {
                return true;
            }
        }

        return false;
    }

    private static async Task ExecuteStepsAsync(
        IReadOnlyList<ISagaActivityStep<TState>> steps,
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        for (int i = 0; i < steps.Count; i++)
        {
            await steps[i].ExecuteAsync(context, host, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class SagaExecutionHost(
        SagaMessageDispatcher<TStateMachine, TState> owner,
        IBrokerConsumeOutgoingScope? outgoingScope,
        List<(string FromState, string ToState)> transitions)
        : ISagaExecutionHost<TState>
    {
        private int _transitionDepth;

        public bool HasMutated { get; set; }

        public async Task TransitionToAsync(
            BehaviorContext<TState> context,
            SagaState targetState,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(targetState);

            string currentStateName = owner._graph.GetCurrentState(context.Saga);

            // Self-transitions skip leave/enter/finally lifecycle hooks.
            if (StringComparer.Ordinal.Equals(currentStateName, targetState.Name))
            {
                return;
            }

            _transitionDepth++;
            if (_transitionDepth > owner._graph.MaxTransitionDepth)
            {
                throw new SagaTransitionLimitException(
                    $"State machine '{owner._graph.MachineName}' exceeded maximum transition depth ({owner._graph.MaxTransitionDepth}) for saga '{context.Saga.CorrelationId}'.");
            }

            if (owner._graph.BehaviorsByStateName.TryGetValue(currentStateName, out CompiledStateBehavior<TState>? leavingBehavior)
                && leavingBehavior.WhenLeaveSteps.Count > 0)
            {
                await ExecuteStepsAsync(leavingBehavior.WhenLeaveSteps, context, this, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (owner._graph.WhenLeaveAnySteps.Count > 0)
            {
                await ExecuteStepsAsync(owner._graph.WhenLeaveAnySteps, context, this, cancellationToken)
                    .ConfigureAwait(false);
            }

            owner._graph.SetCurrentState(context.Saga, targetState.Name);
            HasMutated = true;
            transitions.Add((currentStateName, targetState.Name));

            if (owner._graph.BehaviorsByStateName.TryGetValue(targetState.Name, out CompiledStateBehavior<TState>? enteringBehavior)
                && enteringBehavior.WhenEnterSteps.Count > 0)
            {
                await ExecuteStepsAsync(enteringBehavior.WhenEnterSteps, context, this, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (owner._graph.WhenEnterAnySteps.Count > 0)
            {
                await ExecuteStepsAsync(owner._graph.WhenEnterAnySteps, context, this, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (StringComparer.Ordinal.Equals(targetState.Name, owner._graph.FinalState.Name)
                && owner._graph.FinallySteps.Count > 0)
            {
                await ExecuteStepsAsync(owner._graph.FinallySteps, context, this, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        public Task FinalizeAsync(BehaviorContext<TState> context, CancellationToken cancellationToken) =>
            TransitionToAsync(context, owner._graph.FinalState, cancellationToken);

        public async Task ScheduleAsync<TScheduled>(
            BehaviorContext<TState> context,
            SagaSchedule<TState, TScheduled> schedule,
            TScheduled message,
            TimeSpan? delayOverride,
            Action<SendContext<TScheduled>>? configure,
            CancellationToken cancellationToken)
            where TScheduled : class
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(schedule);
            ArgumentNullException.ThrowIfNull(message);

            Guid? priorToken = schedule.GetTokenId?.Invoke(context.Saga);
            if (priorToken is { } oldToken && oldToken != Guid.Empty)
            {
                await BestEffortCancelPriorTokenAsync(context, schedule.Name, oldToken, cancellationToken)
                    .ConfigureAwait(false);
            }

            TimeSpan delay = delayOverride
                ?? schedule.DelayProvider?.Invoke(context)
                ?? schedule.Delay
                ?? throw new ServiceBrokerConfigurationException(
                    $"Schedule '{schedule.Name}' on state machine '{owner._graph.MachineName}' does not define a delay.");

            Guid tokenId = Guid.CreateVersion7();
            Guid sagaId = context.Saga.CorrelationId;

            ScheduledMessageHandle handle;
            if (schedule.UsePublish)
            {
                handle = await context.ConsumeContext.SchedulePublishAsync(
                    delay,
                    message,
                    publishCtx =>
                    {
                        SagaCorrelationHeaderHelper.ApplySagaCorrelation(context, publishCtx, overwriteCorrelationId: true);
                        if (schedule.UsePartitionKey)
                        {
                            publishCtx.PartitionKey = sagaId.ToString("D");
                        }

                        if (configure is not null)
                        {
                            var sendAdapter = new SendContext<TScheduled>(message)
                            {
                                MessageId = publishCtx.MessageId,
                                CorrelationId = publishCtx.CorrelationId,
                                CausationId = publishCtx.CausationId,
                                ConversationId = publishCtx.ConversationId,
                                TimeToLive = publishCtx.TimeToLive,
                                ScheduledEnqueueTime = publishCtx.ScheduledEnqueueTime,
                                PartitionKey = publishCtx.PartitionKey,
                                DestinationEndpoint = publishCtx.DestinationEndpoint,
                            };
                            foreach ((string key, string value) in publishCtx.Headers)
                            {
                                sendAdapter.Headers[key] = value;
                            }

                            configure(sendAdapter);

                            publishCtx.MessageId = sendAdapter.MessageId;
                            publishCtx.CorrelationId = sendAdapter.CorrelationId;
                            publishCtx.CausationId = sendAdapter.CausationId;
                            publishCtx.ConversationId = sendAdapter.ConversationId;
                            publishCtx.TimeToLive = sendAdapter.TimeToLive;
                            publishCtx.ScheduledEnqueueTime = sendAdapter.ScheduledEnqueueTime;
                            publishCtx.PartitionKey = sendAdapter.PartitionKey;
                            publishCtx.DestinationEndpoint = sendAdapter.DestinationEndpoint;
                            publishCtx.Headers.Clear();
                            foreach ((string key, string value) in sendAdapter.Headers)
                            {
                                publishCtx.Headers[key] = value;
                            }
                        }

                        publishCtx.ScheduleTokenId = tokenId;
                        publishCtx.Headers[SagaHeaders.ScheduleTokenId] = tokenId.ToString("D");
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                string destination = schedule.DestinationEndpoint
                    ?? outgoingScope?.CurrentEndpointName
                    ?? owner._defaultEndpointName;

                handle = await context.ConsumeContext.ScheduleSendAsync(
                    destination,
                    delay,
                    message,
                    sendCtx =>
                    {
                        SagaCorrelationHeaderHelper.ApplySagaCorrelation(context, sendCtx, overwriteCorrelationId: true);
                        if (schedule.UsePartitionKey)
                        {
                            sendCtx.PartitionKey = sagaId.ToString("D");
                        }

                        configure?.Invoke(sendCtx);
                        sendCtx.ScheduleTokenId = tokenId;
                        sendCtx.Headers[SagaHeaders.ScheduleTokenId] = tokenId.ToString("D");
                    },
                    cancellationToken).ConfigureAwait(false);
            }

            schedule.SetTokenId?.Invoke(context.Saga, handle.TokenId);
            HasMutated = true;

            SagaRuntimeLog.LogScheduleCreated(
                owner._logger,
                owner._graph.MachineName,
                schedule.Name,
                sagaId,
                handle.TokenId,
                delay.TotalMilliseconds);
        }

        public async Task UnscheduleAsync<TScheduled>(
            BehaviorContext<TState> context,
            SagaSchedule<TState, TScheduled> schedule,
            CancellationToken cancellationToken)
            where TScheduled : class
        {
            ArgumentNullException.ThrowIfNull(context);
            ArgumentNullException.ThrowIfNull(schedule);

            Guid? existingToken = schedule.GetTokenId?.Invoke(context.Saga);
            if (existingToken is null)
            {
                return;
            }

            schedule.SetTokenId?.Invoke(context.Saga, null);
            HasMutated = true;

            if (existingToken.Value == Guid.Empty)
            {
                return;
            }

            await CancelScheduledTokenAsync(context, existingToken.Value, cancellationToken).ConfigureAwait(false);

            SagaRuntimeLog.LogScheduleCancelled(
                owner._logger,
                owner._graph.MachineName,
                schedule.Name,
                context.Saga.CorrelationId,
                existingToken.Value);
        }

        private async Task BestEffortCancelPriorTokenAsync(
            BehaviorContext<TState> context,
            string scheduleName,
            Guid oldToken,
            CancellationToken cancellationToken)
        {
            try
            {
                await CancelScheduledTokenAsync(context, oldToken, cancellationToken).ConfigureAwait(false);

                SagaRuntimeLog.LogScheduleCancelled(
                    owner._logger,
                    owner._graph.MachineName,
                    scheduleName,
                    context.Saga.CorrelationId,
                    oldToken);
            }
            catch (Exception ex) when (
                ex is not OutOfMemoryException
                && !(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                // Best-effort cancellation on reschedule: stale-token guard protects against late deliveries.
            }
        }

        private Task<bool> CancelScheduledTokenAsync(
            BehaviorContext<TState> context,
            Guid tokenId,
            CancellationToken cancellationToken)
        {
            // When an active outgoing sink override is present (e.g., transactional outbox/inbox),
            // delegate to scoped IMessageScheduler so OutboxMessageScheduler runs its 3-stage cancellation
            // atomically with the active sink/store; otherwise use ConsumeContext directly so the
            // broker's AtomicOutgoingBuffer stays atomic even when UseBusOutbox() is registered without an inbox.
            if (outgoingScope?.CurrentSink is not null)
            {
                IMessageScheduler? scopedScheduler = context.Services.GetService<IMessageScheduler>();
                if (scopedScheduler is not null)
                {
                    return scopedScheduler.CancelScheduledAsync(tokenId, cancellationToken);
                }
            }

            return context.ConsumeContext.CancelScheduledAsync(tokenId, cancellationToken);
        }
        private sealed class SagaTransitionLimitException(string message) : SagaException(message);
    }
}
