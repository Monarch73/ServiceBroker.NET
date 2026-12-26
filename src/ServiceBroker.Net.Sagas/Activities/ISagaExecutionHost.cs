using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Internal execution contract supplied by the saga runtime host when running compiled activity steps.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
internal interface ISagaExecutionHost<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Transitions the saga instance to <paramref name="targetState"/>, firing leave/enter/finally hooks on actual change.
    /// </summary>
    Task TransitionToAsync(BehaviorContext<TState> context, SagaState targetState, CancellationToken cancellationToken);

    /// <summary>
    /// Transitions the saga instance to the machine's final state.
    /// </summary>
    Task FinalizeAsync(BehaviorContext<TState> context, CancellationToken cancellationToken);

    /// <summary>
    /// Schedules a future message using the configured schedule metadata and stale-timeout token header.
    /// </summary>
    Task ScheduleAsync<TScheduled>(
        BehaviorContext<TState> context,
        SagaSchedule<TState, TScheduled> schedule,
        TScheduled message,
        TimeSpan? delayOverride,
        Action<SendContext<TScheduled>>? configure,
        CancellationToken cancellationToken)
        where TScheduled : class;

    /// <summary>
    /// Cancels any currently pending scheduled message for <paramref name="schedule"/> and clears its token property.
    /// </summary>
    Task UnscheduleAsync<TScheduled>(
        BehaviorContext<TState> context,
        SagaSchedule<TState, TScheduled> schedule,
        CancellationToken cancellationToken)
        where TScheduled : class;
}
