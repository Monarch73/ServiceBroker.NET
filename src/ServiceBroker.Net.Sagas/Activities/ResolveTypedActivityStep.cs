using Microsoft.Extensions.DependencyInjection;

namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class ResolveTypedActivityStep<TState, TMessage, TActivity>
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TMessage : class
    where TActivity : class, ISagaActivity<TState, TMessage>
{
    public Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var typedContext = (BehaviorContext<TState, TMessage>)context;
        TActivity activity = ActivatorUtilities.GetServiceOrCreateInstance<TActivity>(context.Services);
        return activity.ExecuteAsync(typedContext, cancellationToken);
    }
}
