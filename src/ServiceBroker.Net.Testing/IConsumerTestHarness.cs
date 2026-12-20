namespace ServiceBroker.Net.Testing;

/// <summary>
/// Provides live filtered observation probes scoped to a single consumer CLR type <typeparamref name="TConsumer"/>.
/// </summary>
/// <typeparam name="TConsumer">The consumer CLR type to filter observations for.</typeparam>
public interface IConsumerTestHarness<TConsumer>
    where TConsumer : class
{
    /// <summary>
    /// Gets the live filtered list of messages consumed by <typeparamref name="TConsumer"/>.
    /// </summary>
    IConsumedMessageList Consumed { get; }

    /// <summary>
    /// Gets the live filtered list of faulted attempts executed by <typeparamref name="TConsumer"/>.
    /// </summary>
    IFaultedMessageList Faulted { get; }
}
