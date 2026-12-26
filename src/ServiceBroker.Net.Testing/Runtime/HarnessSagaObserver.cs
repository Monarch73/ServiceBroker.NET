using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Persistence;

namespace ServiceBroker.Net.Testing.Runtime;

internal sealed class HarnessSagaObserver<TState> : ISagaObserver<TState>
    where TState : class, ISagaState
{
    private readonly SagaHarnessRegistry _registry;

    public HarnessSagaObserver(SagaHarnessRegistry registry)
    {
        ArgumentNullException.ThrowIfNull(registry);
        _registry = registry;
    }

    public Task OnCreatedAsync(
        TState instance,
        string machineName,
        string eventName,
        CancellationToken cancellationToken = default)
    {
        _registry.RecordCreated(machineName, instance);
        return Task.CompletedTask;
    }

    public Task OnTransitionedAsync(
        TState instance,
        string machineName,
        string eventName,
        string fromState,
        string toState,
        CancellationToken cancellationToken = default)
    {
        _registry.RecordUpdated(machineName, instance);
        return Task.CompletedTask;
    }

    public Task OnUpdatedAsync(
        TState instance,
        string machineName,
        string eventName,
        CancellationToken cancellationToken = default)
    {
        _registry.RecordUpdated(machineName, instance);
        return Task.CompletedTask;
    }

    public Task OnFinalizedAsync(
        TState instance,
        string machineName,
        string eventName,
        bool deleted,
        CancellationToken cancellationToken = default)
    {
        _registry.RecordFinalized(machineName, instance, deleted);
        return Task.CompletedTask;
    }
}
