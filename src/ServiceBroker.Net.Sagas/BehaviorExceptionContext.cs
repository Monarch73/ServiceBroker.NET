using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Execution context passed to <c>Catch&lt;TException&gt;</c> compensation and error-handling activities.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The triggering message contract type.</typeparam>
/// <typeparam name="TException">The caught exception type.</typeparam>
public sealed class BehaviorExceptionContext<TState, TMessage, TException> : BehaviorContext<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
    where TException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="BehaviorExceptionContext{TState, TMessage, TException}"/> class.
    /// </summary>
    /// <param name="saga">The current saga state instance.</param>
    /// <param name="consumeContext">The active typed message consume context.</param>
    /// <param name="services">The scoped service provider for the active delivery.</param>
    /// <param name="exception">The caught exception instance.</param>
    /// <param name="cancellationToken">The cancellation token for the current delivery.</param>
    public BehaviorExceptionContext(
        TState saga,
        ConsumeContext<TMessage> consumeContext,
        IServiceProvider services,
        TException exception,
        CancellationToken cancellationToken)
        : base(saga, consumeContext, services, cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(exception);
        Exception = exception;
    }

    /// <summary>
    /// Gets the caught exception instance.
    /// </summary>
    public TException Exception { get; }
}
