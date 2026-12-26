namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Fluent configurator for branching saga execution based on a discriminated key selector.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The triggering message contract type.</typeparam>
/// <typeparam name="TKey">The non-null branch key type.</typeparam>
public interface ISwitchActivityConfigurator<TState, TMessage, TKey>
    where TState : class, ISagaState
    where TMessage : class
    where TKey : notnull
{
    /// <summary>
    /// Registers an activity pipeline executed when the selector produces <paramref name="key"/>.
    /// </summary>
    /// <param name="key">The key value matching this branch.</param>
    /// <param name="configure">Callback composing the branch activity pipeline.</param>
    /// <returns>The updated switch configurator.</returns>
    ISwitchActivityConfigurator<TState, TMessage, TKey> WhenCase(
        TKey key,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> configure);

    /// <summary>
    /// Registers a fallback activity pipeline executed when no <see cref="WhenCase"/> matches.
    /// </summary>
    /// <param name="configure">Callback composing the default branch activity pipeline.</param>
    /// <returns>The updated switch configurator.</returns>
    ISwitchActivityConfigurator<TState, TMessage, TKey> DefaultCase(
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> configure);
}
