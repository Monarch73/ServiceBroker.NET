using ServiceBroker.Net.Sagas.Exceptions;

namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class CatchActivityStep<TState, TMessage, TException>(
    IReadOnlyList<ISagaActivityStep<TState>> guardedSteps,
    IReadOnlyList<ISagaActivityStep<TState>> catchSteps,
    bool rethrow)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TMessage : class
    where TException : Exception
{
    private readonly IReadOnlyList<ISagaActivityStep<TState>> _guardedSteps =
        guardedSteps ?? throw new ArgumentNullException(nameof(guardedSteps));

    private readonly IReadOnlyList<ISagaActivityStep<TState>> _catchSteps =
        catchSteps ?? throw new ArgumentNullException(nameof(catchSteps));

    public async Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        try
        {
            for (int i = 0; i < _guardedSteps.Count; i++)
            {
                await _guardedSteps[i].ExecuteAsync(context, host, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (TException ex) when (
            ex is not OutOfMemoryException
            and not SagaConcurrencyException
            && !(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            var typedContext = (BehaviorContext<TState, TMessage>)context;
            var exceptionContext = new BehaviorExceptionContext<TState, TMessage, TException>(
                typedContext.Saga,
                typedContext.ConsumeContext,
                typedContext.Services,
                ex,
                cancellationToken);

            for (int i = 0; i < _catchSteps.Count; i++)
            {
                await _catchSteps[i].ExecuteAsync(exceptionContext, host, cancellationToken).ConfigureAwait(false);
            }

            if (rethrow)
            {
                throw;
            }
        }
    }
}
