using Microsoft.Extensions.DependencyInjection;

namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class ResolveActivityStep<TState, TActivity>
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TActivity : class, ISagaActivity<TState>
{
    public Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        TActivity activity = ActivatorUtilities.GetServiceOrCreateInstance<TActivity>(context.Services);
        return activity.ExecuteAsync(context, cancellationToken);
    }
}
