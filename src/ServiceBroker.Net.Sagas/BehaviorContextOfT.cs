using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Execution context passed to strongly typed saga activities triggered by <typeparamref name="TMessage"/>.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The incoming message contract type.</typeparam>
public class BehaviorContext<TState, TMessage> : BehaviorContext<TState>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Initializes a new instance of the <see cref="BehaviorContext{TState, TMessage}"/> class.
    /// </summary>
    /// <param name="saga">The current saga state instance.</param>
    /// <param name="consumeContext">The active typed message consume context.</param>
    /// <param name="services">The scoped service provider for resolving dependencies and activities.</param>
    /// <param name="cancellationToken">The cancellation token for the current delivery.</param>
    public BehaviorContext(
        TState saga,
        ConsumeContext<TMessage> consumeContext,
        IServiceProvider services,
        CancellationToken cancellationToken)
        : base(saga, consumeContext, services, cancellationToken)
    {
        ConsumeContext = consumeContext;
        Message = consumeContext.Message;
    }

    /// <summary>
    /// Gets the deserialized triggering message payload.
    /// </summary>
    public TMessage Message { get; }

    /// <summary>
    /// Gets the strongly typed broker consume context for the triggering message.
    /// </summary>
    public new ConsumeContext<TMessage> ConsumeContext { get; }
}
