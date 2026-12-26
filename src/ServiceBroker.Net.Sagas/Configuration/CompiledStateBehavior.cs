using ServiceBroker.Net.Sagas.Activities;

namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class CompiledStateBehavior<TState>(
    SagaState state,
    IReadOnlyDictionary<string, IReadOnlyList<ISagaActivityStep<TState>>> eventHandlers,
    IReadOnlySet<string> ignoredEvents,
    IReadOnlyList<ISagaActivityStep<TState>> whenEnterSteps,
    IReadOnlyList<ISagaActivityStep<TState>> whenLeaveSteps)
    where TState : class, ISagaState
{
    public SagaState State { get; } = state;

    public IReadOnlyDictionary<string, IReadOnlyList<ISagaActivityStep<TState>>> EventHandlers { get; } = eventHandlers;

    public IReadOnlySet<string> IgnoredEvents { get; } = ignoredEvents;

    public IReadOnlyList<ISagaActivityStep<TState>> WhenEnterSteps { get; } = whenEnterSteps;

    public IReadOnlyList<ISagaActivityStep<TState>> WhenLeaveSteps { get; } = whenLeaveSteps;
}
