using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class RespondActivityStep<TState, TResponse>(
    Func<BehaviorContext<TState>, Task<TResponse>> responseFactory,
    Action<BehaviorContext<TState>, SendContext<TResponse>>? configure)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TResponse : class
{
    private readonly Func<BehaviorContext<TState>, Task<TResponse>> _responseFactory =
        responseFactory ?? throw new ArgumentNullException(nameof(responseFactory));

    public async Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        TResponse response = await _responseFactory(context).ConfigureAwait(false);
        ArgumentNullException.ThrowIfNull(response);

        await context.ConsumeContext.RespondAsync(
            response,
            sendCtx =>
            {
                SagaCorrelationHeaderHelper.ApplySagaCorrelation(context, sendCtx);
                configure?.Invoke(context, sendCtx);
            },
            cancellationToken).ConfigureAwait(false);
    }
}
