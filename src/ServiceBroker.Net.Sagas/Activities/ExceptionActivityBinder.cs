using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Fluent builder for composing saga compensation and error-handling activities inside <c>Catch&lt;TException&gt;</c>.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The triggering message contract type.</typeparam>
/// <typeparam name="TException">The caught exception type.</typeparam>
public sealed class ExceptionActivityBinder<TState, TMessage, TException>
    where TState : class, ISagaState
    where TMessage : class
    where TException : Exception
{
    private readonly List<ISagaActivityStep<TState>> _steps = [];

    /// <summary>
    /// Initializes a new instance of the <see cref="ExceptionActivityBinder{TState, TMessage, TException}"/> class.
    /// </summary>
    internal ExceptionActivityBinder()
    {
    }

    /// <summary>
    /// Gets the compiled sequence of exception-handling steps.
    /// </summary>
    internal IReadOnlyList<ISagaActivityStep<TState>> Steps => _steps;

    /// <summary>
    /// Gets a value indicating whether the caught exception should be rethrown after the handler runs.
    /// </summary>
    internal bool ShouldRethrow { get; private set; }

    /// <summary>Appends a synchronous callback receiving the exception context.</summary>
    /// <param name="action">The callback to invoke.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Then(
        Action<BehaviorExceptionContext<TState, TMessage, TException>> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        _steps.Add(new ActionActivityStep<TState>(ctx => action((BehaviorExceptionContext<TState, TMessage, TException>)ctx)));
        return this;
    }

    /// <summary>Appends an asynchronous callback receiving the exception context.</summary>
    /// <param name="action">The asynchronous callback to invoke.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> ThenAsync(
        Func<BehaviorExceptionContext<TState, TMessage, TException>, Task> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        _steps.Add(new AsyncActionActivityStep<TState>(ctx => action((BehaviorExceptionContext<TState, TMessage, TException>)ctx)));
        return this;
    }

    /// <summary>Publishes an event message created synchronously from the exception context.</summary>
    /// <typeparam name="TEvent">The event contract type.</typeparam>
    /// <param name="messageFactory">Factory creating the event message.</param>
    /// <param name="configure">Optional outgoing publish metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Publish<TEvent>(
        Func<BehaviorExceptionContext<TState, TMessage, TException>, TEvent> messageFactory,
        Action<BehaviorExceptionContext<TState, TMessage, TException>, PublishContext<TEvent>>? configure = null)
        where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, PublishContext<TEvent>>? adaptedConfigure = configure is null
            ? null
            : (ctx, pubCtx) => configure((BehaviorExceptionContext<TState, TMessage, TException>)ctx, pubCtx);
        _steps.Add(new PublishActivityStep<TState, TEvent>(
            ctx => Task.FromResult(messageFactory((BehaviorExceptionContext<TState, TMessage, TException>)ctx)),
            adaptedConfigure));
        return this;
    }

    /// <summary>Publishes an event message created asynchronously from the exception context.</summary>
    /// <typeparam name="TEvent">The event contract type.</typeparam>
    /// <param name="messageFactory">Asynchronous factory creating the event message.</param>
    /// <param name="configure">Optional outgoing publish metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> PublishAsync<TEvent>(
        Func<BehaviorExceptionContext<TState, TMessage, TException>, Task<TEvent>> messageFactory,
        Action<BehaviorExceptionContext<TState, TMessage, TException>, PublishContext<TEvent>>? configure = null)
        where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, PublishContext<TEvent>>? adaptedConfigure = configure is null
            ? null
            : (ctx, pubCtx) => configure((BehaviorExceptionContext<TState, TMessage, TException>)ctx, pubCtx);
        _steps.Add(new PublishActivityStep<TState, TEvent>(
            ctx => messageFactory((BehaviorExceptionContext<TState, TMessage, TException>)ctx),
            adaptedConfigure));
        return this;
    }

    /// <summary>Sends a command point-to-point to <paramref name="endpointName"/>.</summary>
    /// <typeparam name="TCommand">The command contract type.</typeparam>
    /// <param name="endpointName">The destination receive endpoint name.</param>
    /// <param name="messageFactory">Factory creating the command message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Send<TCommand>(
        string endpointName,
        Func<BehaviorExceptionContext<TState, TMessage, TException>, TCommand> messageFactory,
        Action<BehaviorExceptionContext<TState, TMessage, TException>, SendContext<TCommand>>? configure = null)
        where TCommand : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, SendContext<TCommand>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorExceptionContext<TState, TMessage, TException>)ctx, sendCtx);
        _steps.Add(new SendActivityStep<TState, TCommand>(
            _ => endpointName,
            ctx => Task.FromResult(messageFactory((BehaviorExceptionContext<TState, TMessage, TException>)ctx)),
            adaptedConfigure));
        return this;
    }

    /// <summary>Responds directly to the caller of the triggering request message.</summary>
    /// <typeparam name="TResponse">The response contract type.</typeparam>
    /// <param name="responseFactory">Factory creating the response message.</param>
    /// <param name="configure">Optional outgoing response metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Respond<TResponse>(
        Func<BehaviorExceptionContext<TState, TMessage, TException>, TResponse> responseFactory,
        Action<BehaviorExceptionContext<TState, TMessage, TException>, SendContext<TResponse>>? configure = null)
        where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(responseFactory);
        Action<BehaviorContext<TState>, SendContext<TResponse>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorExceptionContext<TState, TMessage, TException>)ctx, sendCtx);
        _steps.Add(new RespondActivityStep<TState, TResponse>(
            ctx => Task.FromResult(responseFactory((BehaviorExceptionContext<TState, TMessage, TException>)ctx)),
            adaptedConfigure));
        return this;
    }

    /// <summary>Asynchronously responds directly to the caller of the triggering request message.</summary>
    /// <typeparam name="TResponse">The response contract type.</typeparam>
    /// <param name="responseFactory">Asynchronous factory creating the response message.</param>
    /// <param name="configure">Optional outgoing response metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> RespondAsync<TResponse>(
        Func<BehaviorExceptionContext<TState, TMessage, TException>, Task<TResponse>> responseFactory,
        Action<BehaviorExceptionContext<TState, TMessage, TException>, SendContext<TResponse>>? configure = null)
        where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(responseFactory);
        Action<BehaviorContext<TState>, SendContext<TResponse>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorExceptionContext<TState, TMessage, TException>)ctx, sendCtx);
        _steps.Add(new RespondActivityStep<TState, TResponse>(
            ctx => responseFactory((BehaviorExceptionContext<TState, TMessage, TException>)ctx),
            adaptedConfigure));
        return this;
    }

    /// <summary>Schedules a future message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule.</param>
    /// <param name="messageFactory">Factory creating the scheduled message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Schedule<TScheduled>(
        SagaSchedule<TState, TScheduled> schedule,
        Func<BehaviorExceptionContext<TState, TMessage, TException>, TScheduled> messageFactory,
        Action<BehaviorExceptionContext<TState, TMessage, TException>, SendContext<TScheduled>>? configure = null)
        where TScheduled : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, SendContext<TScheduled>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorExceptionContext<TState, TMessage, TException>)ctx, sendCtx);
        _steps.Add(new ScheduleActivityStep<TState, TScheduled>(
            schedule,
            ctx => Task.FromResult(messageFactory((BehaviorExceptionContext<TState, TMessage, TException>)ctx)),
            null,
            adaptedConfigure));
        return this;
    }

    /// <summary>Cancels any pending scheduled message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule to cancel.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Unschedule<TScheduled>(SagaSchedule<TState, TScheduled> schedule)
        where TScheduled : class
    {
        _steps.Add(new UnscheduleActivityStep<TState, TScheduled>(schedule));
        return this;
    }

    /// <summary>Transitions the saga instance to <paramref name="targetState"/>.</summary>
    /// <param name="targetState">The destination state.</param>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> TransitionTo(SagaState targetState)
    {
        _steps.Add(new TransitionToActivityStep<TState>(targetState));
        return this;
    }

    /// <summary>Transitions the saga instance to the machine's final state.</summary>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Finalize()
    {
        _steps.Add(new FinalizeActivityStep<TState>());
        return this;
    }

    /// <summary>Rethrows the caught exception after executing the handler steps.</summary>
    /// <returns>The updated binder.</returns>
    public ExceptionActivityBinder<TState, TMessage, TException> Rethrow()
    {
        ShouldRethrow = true;
        return this;
    }
}
