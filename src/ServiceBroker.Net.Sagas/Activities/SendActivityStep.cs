using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class SendActivityStep<TState, TCommand>(
    Func<BehaviorContext<TState>, string> endpointFactory,
    Func<BehaviorContext<TState>, Task<TCommand>> messageFactory,
    Action<BehaviorContext<TState>, SendContext<TCommand>>? configure)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TCommand : class
{
    private readonly Func<BehaviorContext<TState>, string> _endpointFactory =
        endpointFactory ?? throw new ArgumentNullException(nameof(endpointFactory));

    private readonly Func<BehaviorContext<TState>, Task<TCommand>> _messageFactory =
        messageFactory ?? throw new ArgumentNullException(nameof(messageFactory));

    public async Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string endpointName = _endpointFactory(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);

        TCommand message = await _messageFactory(context).ConfigureAwait(false);
        ArgumentNullException.ThrowIfNull(message);

        ISendEndpoint endpoint = await context.ConsumeContext
            .GetSendEndpointAsync(endpointName, cancellationToken)
            .ConfigureAwait(false);

        await endpoint.SendAsync(
            message,
            sendCtx =>
            {
                SagaCorrelationHeaderHelper.ApplySagaCorrelation(context, sendCtx);
                configure?.Invoke(context, sendCtx);
            },
            cancellationToken).ConfigureAwait(false);
    }
}
