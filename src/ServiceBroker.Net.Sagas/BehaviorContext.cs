using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Execution context passed to untyped saga lifecycle and transition activities.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public class BehaviorContext<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Initializes a new instance of the <see cref="BehaviorContext{TState}"/> class.
    /// </summary>
    /// <param name="saga">The current saga state instance.</param>
    /// <param name="consumeContext">The active message consume context.</param>
    /// <param name="services">The scoped service provider for resolving dependencies and activities.</param>
    /// <param name="cancellationToken">The cancellation token for the current delivery.</param>
    public BehaviorContext(
        TState saga,
        ConsumeContext consumeContext,
        IServiceProvider services,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(saga);
        ArgumentNullException.ThrowIfNull(consumeContext);
        ArgumentNullException.ThrowIfNull(services);

        Saga = saga;
        ConsumeContext = consumeContext;
        Services = services;
        CancellationToken = cancellationToken;
    }

    /// <summary>
    /// Gets the saga state instance being mutated by the current event.
    /// </summary>
    public TState Saga { get; }

    /// <summary>
    /// Gets the underlying broker consume context for sending, publishing, responding, and inspecting headers.
    /// </summary>
    public ConsumeContext ConsumeContext { get; }

    /// <summary>
    /// Gets the scoped <see cref="IServiceProvider"/> for the active message delivery.
    /// </summary>
    public IServiceProvider Services { get; }

    /// <summary>
    /// Gets the cancellation token bound to the active message delivery.
    /// </summary>
    public CancellationToken CancellationToken { get; }
}
