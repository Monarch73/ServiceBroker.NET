namespace ServiceBroker.Net.Testing.Observation;

internal sealed class ConsumerTestHarness<TConsumer> : IConsumerTestHarness<TConsumer>
    where TConsumer : class
{
    public ConsumerTestHarness(ConsumedMessageList consumed, FaultedMessageList faulted)
    {
        ArgumentNullException.ThrowIfNull(consumed);
        ArgumentNullException.ThrowIfNull(faulted);

        Consumed = new FilteredConsumedMessageList(
            consumed,
            static record => record.ConsumerTypes.Contains(typeof(TConsumer)));

        Faulted = new FilteredFaultedMessageList(
            faulted,
            static record => record.ConsumerTypes.Contains(typeof(TConsumer)));
    }

    public IConsumedMessageList Consumed { get; }

    public IFaultedMessageList Faulted { get; }
}
