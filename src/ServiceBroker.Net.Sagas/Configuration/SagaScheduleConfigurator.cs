namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class SagaScheduleConfigurator<TState, TMessage>(SagaSchedule<TState, TMessage> schedule)
    : ISagaScheduleConfigurator<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    private readonly SagaSchedule<TState, TMessage> _schedule = schedule ?? throw new ArgumentNullException(nameof(schedule));

    public TimeSpan? Delay { get; set; }

    public Func<BehaviorContext<TState>, TimeSpan>? DelayProvider { get; set; }

    public bool UsePublish { get; set; }

    public string? DestinationEndpoint { get; set; }

    public bool UsePartitionKey { get; set; } = true;

    public Action<IEventCorrelationConfigurator<TState, TMessage>>? ReceivedConfigurator { get; private set; }

    public void Received(Action<IEventCorrelationConfigurator<TState, TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        ReceivedConfigurator = configure;
    }

    public void ApplyToSchedule()
    {
        _schedule.Delay = Delay;
        _schedule.DelayProvider = DelayProvider;
        _schedule.UsePublish = UsePublish;
        _schedule.DestinationEndpoint = DestinationEndpoint;
        _schedule.UsePartitionKey = UsePartitionKey;
        _schedule.IsConfigured = true;
    }
}
