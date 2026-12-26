using System.Linq.Expressions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Configuration;

/// <summary>
/// Fluent configurator specifying how an incoming <typeparamref name="TMessage"/> correlates to a
/// <typeparamref name="TState"/> saga instance and how missing or newly initiated instances are handled.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The incoming message contract type.</typeparam>
public interface IEventCorrelationConfigurator<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Gets or sets a value indicating whether this event may insert a new saga instance when handled in <c>Initially</c>.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    bool InsertOnInitial { get; set; }

    /// <summary>
    /// Correlates incoming messages by extracting the saga <see cref="ISagaState.CorrelationId"/>.
    /// </summary>
    /// <param name="selector">Selector returning the target correlation identifier.</param>
    /// <returns>The updated configurator.</returns>
    IEventCorrelationConfigurator<TState, TMessage> CorrelateById(Func<ConsumeContext<TMessage>, Guid> selector);

    /// <summary>
    /// Correlates incoming messages using the envelope's <see cref="ConsumeContext.CorrelationId"/> header.
    /// </summary>
    /// <returns>The updated configurator.</returns>
    IEventCorrelationConfigurator<TState, TMessage> CorrelateByContextId();

    /// <summary>
    /// Correlates incoming messages by matching a saga state property against a value extracted from the message.
    /// Translates to parameterized SQL on durable stores and evaluates a cached compiled getter in memory.
    /// </summary>
    /// <typeparam name="TProperty">The correlated property type.</typeparam>
    /// <param name="stateProperty">Expression selecting the persisted property on <typeparamref name="TState"/>.</param>
    /// <param name="messageSelector">Selector extracting the lookup value from the incoming message context.</param>
    /// <returns>The updated configurator.</returns>
    IEventCorrelationConfigurator<TState, TMessage> CorrelateBy<TProperty>(
        Expression<Func<TState, TProperty>> stateProperty,
        Func<ConsumeContext<TMessage>, TProperty> messageSelector);

    /// <summary>
    /// Supplies the identifier assigned to a newly initiated saga instance (commonly used with <see cref="CorrelateBy{TProperty}"/>).
    /// </summary>
    /// <param name="selector">Selector producing the new saga <see cref="ISagaState.CorrelationId"/>.</param>
    /// <returns>The updated configurator.</returns>
    IEventCorrelationConfigurator<TState, TMessage> SelectId(Func<ConsumeContext<TMessage>, Guid> selector);

    /// <summary>
    /// Supplies a custom factory creating a new <typeparamref name="TState"/> instance when initiating a saga.
    /// </summary>
    /// <param name="factory">Factory returning the initialized saga state instance.</param>
    /// <returns>The updated configurator.</returns>
    IEventCorrelationConfigurator<TState, TMessage> SetSagaFactory(Func<ConsumeContext<TMessage>, TState> factory);

    /// <summary>
    /// Configures the policy invoked when no saga instance matches this event and it cannot initiate a new one.
    /// </summary>
    /// <param name="configure">Callback configuring the missing-instance policy.</param>
    /// <returns>The updated configurator.</returns>
    IEventCorrelationConfigurator<TState, TMessage> OnMissingInstance(Action<IMissingInstanceConfigurator<TState, TMessage>> configure);
}
