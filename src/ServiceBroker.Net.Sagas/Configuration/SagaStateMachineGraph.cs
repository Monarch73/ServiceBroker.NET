using ServiceBroker.Net.Sagas.Activities;

namespace ServiceBroker.Net.Sagas.Configuration;

/// <summary>
/// Immutable compiled definition of a <see cref="ServiceBrokerStateMachine{TState}"/> produced once at startup.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
internal sealed class SagaStateMachineGraph<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Default guard preventing infinite chained transitions inside a single event dispatch.
    /// </summary>
    public const int DefaultMaxTransitionDepth = 32;

    public required string MachineName { get; init; }

    public required Type StateMachineType { get; init; }

    public required SagaState InitialState { get; init; }

    public required SagaState FinalState { get; init; }

    public required Func<TState, string> GetCurrentState { get; init; }

    public required Action<TState, string> SetCurrentState { get; init; }

    public required IReadOnlyDictionary<string, SagaState> States { get; init; }

    public required IReadOnlyDictionary<string, SagaEvent> Events { get; init; }

    public required IReadOnlyDictionary<Type, SagaEvent> EventsByMessageType { get; init; }

    public required IReadOnlyDictionary<string, ICompiledEventCorrelation> CorrelationsByEventName { get; init; }

    public required IReadOnlyDictionary<string, ICompiledSagaSchedule<TState>> SchedulesByName { get; init; }

    public required IReadOnlyDictionary<string, CompiledStateBehavior<TState>> BehaviorsByStateName { get; init; }

    public required IReadOnlyDictionary<string, IReadOnlyList<ISagaActivityStep<TState>>> DuringAnyHandlers { get; init; }

    public required IReadOnlySet<string> DuringAnyIgnoredEvents { get; init; }

    public required IReadOnlyList<ISagaActivityStep<TState>> WhenEnterAnySteps { get; init; }

    public required IReadOnlyList<ISagaActivityStep<TState>> WhenLeaveAnySteps { get; init; }

    public required IReadOnlyList<ISagaActivityStep<TState>> FinallySteps { get; init; }

    public required IReadOnlyList<CompiledCompositeEvent<TState>> CompositeEvents { get; init; }

    public required bool HasDefaultConstructor { get; init; }

    public required bool CompleteWhenFinalized { get; init; }

    public required Func<TState, bool>? IsCompletedPredicate { get; init; }

    public required UnhandledEventBehavior UnhandledEventBehavior { get; init; }

    public int MaxTransitionDepth { get; init; } = DefaultMaxTransitionDepth;
}
