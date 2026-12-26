using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class PublishActivityStep<TState, TEvent>(
    Func<BehaviorContext<TState>, Task<TEvent>> messageFactory,
    Action<BehaviorContext<TState>, PublishContext<TEvent>>? configure)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TEvent : class
{
    private readonly Func<BehaviorContext<TState>, Task<TEvent>> _messageFactory =
        messageFactory ?? throw new ArgumentNullException(nameof(messageFactory));

    public async Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        TEvent message = await _messageFactory(context).ConfigureAwait(false);
        ArgumentNullException.ThrowIfNull(message);

        await context.ConsumeContext.PublishAsync(
            message,
            publishCtx =>
            {
                SagaCorrelationHeaderHelper.ApplySagaCorrelation(context, publishCtx);
                configure?.Invoke(context, publishCtx);
            },
            cancellationToken).ConfigureAwait(false);
    }
}
