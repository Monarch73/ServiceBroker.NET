using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class ScheduleActivityStep<TState, TScheduled>(
    SagaSchedule<TState, TScheduled> schedule,
    Func<BehaviorContext<TState>, Task<TScheduled>> messageFactory,
    Func<BehaviorContext<TState>, TimeSpan?>? delaySelector,
    Action<BehaviorContext<TState>, SendContext<TScheduled>>? configure)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TScheduled : class
{
    private readonly SagaSchedule<TState, TScheduled> _schedule =
        schedule ?? throw new ArgumentNullException(nameof(schedule));

    private readonly Func<BehaviorContext<TState>, Task<TScheduled>> _messageFactory =
        messageFactory ?? throw new ArgumentNullException(nameof(messageFactory));

    public async Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        TScheduled message = await _messageFactory(context).ConfigureAwait(false);
        ArgumentNullException.ThrowIfNull(message);

        TimeSpan? delayOverride = delaySelector?.Invoke(context);
        Action<SendContext<TScheduled>>? configureCallback = configure is null
            ? null
            : sendCtx => configure(context, sendCtx);

        await host.ScheduleAsync(
            context,
            _schedule,
            message,
            delayOverride,
            configureCallback,
            cancellationToken).ConfigureAwait(false);
    }
}
