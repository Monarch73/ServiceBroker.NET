using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Fluent builder for composing strongly typed saga event activity pipelines triggered by <typeparamref name="TMessage"/>.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The triggering message contract type.</typeparam>
public sealed class EventActivityBinder<TState, TMessage> : IEventActivityBinder<TState>, IActivityStepSource<TState>
    where TState : class, ISagaState
    where TMessage : class
{
    private readonly SagaEvent<TMessage> _sagaEvent;
    private readonly List<ISagaActivityStep<TState>> _steps = [];

    /// <summary>
    /// Initializes a new instance of the <see cref="EventActivityBinder{TState, TMessage}"/> class.
    /// </summary>
    /// <param name="sagaEvent">The strongly typed saga event.</param>
    /// <param name="isIgnored"><see langword="true"/> when this binder marks an ignored event.</param>
    internal EventActivityBinder(SagaEvent<TMessage> sagaEvent, bool isIgnored = false)
    {
        _sagaEvent = sagaEvent ?? throw new ArgumentNullException(nameof(sagaEvent));
        IsIgnored = isIgnored;
    }

    /// <inheritdoc />
    public SagaEvent? SagaEvent => _sagaEvent;

    /// <inheritdoc />
    public bool IsIgnored { get; }

    /// <summary>
    /// Gets the compiled sequence of activity steps added to this binder.
    /// </summary>
    internal IReadOnlyList<ISagaActivityStep<TState>> Steps => _steps;

    IReadOnlyList<ISagaActivityStep<TState>> IActivityStepSource<TState>.Steps => _steps;

    /// <summary>Appends a synchronous state mutation or side-effect callback.</summary>
    /// <param name="action">The callback to invoke.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Then(Action<BehaviorContext<TState, TMessage>> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        _steps.Add(new ActionActivityStep<TState>(ctx => action((BehaviorContext<TState, TMessage>)ctx)));
        return this;
    }

    /// <summary>Appends an asynchronous activity callback.</summary>
    /// <param name="action">The asynchronous callback to invoke.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> ThenAsync(Func<BehaviorContext<TState, TMessage>, Task> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        _steps.Add(new AsyncActionActivityStep<TState>(ctx => action((BehaviorContext<TState, TMessage>)ctx)));
        return this;
    }

    /// <summary>Publishes an event message created synchronously from the typed saga context.</summary>
    /// <typeparam name="TEvent">The event contract type.</typeparam>
    /// <param name="messageFactory">Factory creating the event message.</param>
    /// <param name="configure">Optional outgoing publish metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Publish<TEvent>(
        Func<BehaviorContext<TState, TMessage>, TEvent> messageFactory,
        Action<BehaviorContext<TState, TMessage>, PublishContext<TEvent>>? configure = null)
        where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, PublishContext<TEvent>>? adaptedConfigure = configure is null
            ? null
            : (ctx, pubCtx) => configure((BehaviorContext<TState, TMessage>)ctx, pubCtx);
        _steps.Add(new PublishActivityStep<TState, TEvent>(
            ctx => Task.FromResult(messageFactory((BehaviorContext<TState, TMessage>)ctx)),
            adaptedConfigure));
        return this;
    }

    /// <summary>Publishes an event message created asynchronously from the typed saga context.</summary>
    /// <typeparam name="TEvent">The event contract type.</typeparam>
    /// <param name="messageFactory">Asynchronous factory creating the event message.</param>
    /// <param name="configure">Optional outgoing publish metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> PublishAsync<TEvent>(
        Func<BehaviorContext<TState, TMessage>, Task<TEvent>> messageFactory,
        Action<BehaviorContext<TState, TMessage>, PublishContext<TEvent>>? configure = null)
        where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, PublishContext<TEvent>>? adaptedConfigure = configure is null
            ? null
            : (ctx, pubCtx) => configure((BehaviorContext<TState, TMessage>)ctx, pubCtx);
        _steps.Add(new PublishActivityStep<TState, TEvent>(
            ctx => messageFactory((BehaviorContext<TState, TMessage>)ctx),
            adaptedConfigure));
        return this;
    }

    /// <summary>Sends a command point-to-point to <paramref name="endpointName"/>.</summary>
    /// <typeparam name="TCommand">The command contract type.</typeparam>
    /// <param name="endpointName">The destination receive endpoint name.</param>
    /// <param name="messageFactory">Factory creating the command message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Send<TCommand>(
        string endpointName,
        Func<BehaviorContext<TState, TMessage>, TCommand> messageFactory,
        Action<BehaviorContext<TState, TMessage>, SendContext<TCommand>>? configure = null)
        where TCommand : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, SendContext<TCommand>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new SendActivityStep<TState, TCommand>(
            _ => endpointName,
            ctx => Task.FromResult(messageFactory((BehaviorContext<TState, TMessage>)ctx)),
            adaptedConfigure));
        return this;
    }

    /// <summary>Sends a command point-to-point to a dynamically resolved destination endpoint.</summary>
    /// <typeparam name="TCommand">The command contract type.</typeparam>
    /// <param name="endpointFactory">Selector returning the destination receive endpoint name.</param>
    /// <param name="messageFactory">Factory creating the command message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Send<TCommand>(
        Func<BehaviorContext<TState, TMessage>, string> endpointFactory,
        Func<BehaviorContext<TState, TMessage>, TCommand> messageFactory,
        Action<BehaviorContext<TState, TMessage>, SendContext<TCommand>>? configure = null)
        where TCommand : class
    {
        ArgumentNullException.ThrowIfNull(endpointFactory);
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, SendContext<TCommand>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new SendActivityStep<TState, TCommand>(
            ctx => endpointFactory((BehaviorContext<TState, TMessage>)ctx),
            ctx => Task.FromResult(messageFactory((BehaviorContext<TState, TMessage>)ctx)),
            adaptedConfigure));
        return this;
    }

    /// <summary>Asynchronously creates and sends a command point-to-point to <paramref name="endpointName"/>.</summary>
    /// <typeparam name="TCommand">The command contract type.</typeparam>
    /// <param name="endpointName">The destination receive endpoint name.</param>
    /// <param name="messageFactory">Asynchronous factory creating the command message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> SendAsync<TCommand>(
        string endpointName,
        Func<BehaviorContext<TState, TMessage>, Task<TCommand>> messageFactory,
        Action<BehaviorContext<TState, TMessage>, SendContext<TCommand>>? configure = null)
        where TCommand : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, SendContext<TCommand>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new SendActivityStep<TState, TCommand>(
            _ => endpointName,
            ctx => messageFactory((BehaviorContext<TState, TMessage>)ctx),
            adaptedConfigure));
        return this;
    }

    /// <summary>Responds directly to the caller of the triggering request message.</summary>
    /// <typeparam name="TResponse">The response contract type.</typeparam>
    /// <param name="responseFactory">Factory creating the response message.</param>
    /// <param name="configure">Optional outgoing response metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Respond<TResponse>(
        Func<BehaviorContext<TState, TMessage>, TResponse> responseFactory,
        Action<BehaviorContext<TState, TMessage>, SendContext<TResponse>>? configure = null)
        where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(responseFactory);
        Action<BehaviorContext<TState>, SendContext<TResponse>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new RespondActivityStep<TState, TResponse>(
            ctx => Task.FromResult(responseFactory((BehaviorContext<TState, TMessage>)ctx)),
            adaptedConfigure));
        return this;
    }

    /// <summary>Asynchronously creates and sends a response to the caller of the triggering request message.</summary>
    /// <typeparam name="TResponse">The response contract type.</typeparam>
    /// <param name="responseFactory">Asynchronous factory creating the response message.</param>
    /// <param name="configure">Optional outgoing response metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> RespondAsync<TResponse>(
        Func<BehaviorContext<TState, TMessage>, Task<TResponse>> responseFactory,
        Action<BehaviorContext<TState, TMessage>, SendContext<TResponse>>? configure = null)
        where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(responseFactory);
        Action<BehaviorContext<TState>, SendContext<TResponse>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new RespondActivityStep<TState, TResponse>(
            ctx => responseFactory((BehaviorContext<TState, TMessage>)ctx),
            adaptedConfigure));
        return this;
    }

    /// <summary>Schedules a future message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule.</param>
    /// <param name="messageFactory">Factory creating the scheduled message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Schedule<TScheduled>(
        SagaSchedule<TState, TScheduled> schedule,
        Func<BehaviorContext<TState, TMessage>, TScheduled> messageFactory,
        Action<BehaviorContext<TState, TMessage>, SendContext<TScheduled>>? configure = null)
        where TScheduled : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, SendContext<TScheduled>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new ScheduleActivityStep<TState, TScheduled>(
            schedule,
            ctx => Task.FromResult(messageFactory((BehaviorContext<TState, TMessage>)ctx)),
            null,
            adaptedConfigure));
        return this;
    }

    /// <summary>Schedules a future message with a dynamic per-instance delay override.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule.</param>
    /// <param name="messageFactory">Factory creating the scheduled message.</param>
    /// <param name="delayProvider">Selector computing the delay relative to now.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Schedule<TScheduled>(
        SagaSchedule<TState, TScheduled> schedule,
        Func<BehaviorContext<TState, TMessage>, TScheduled> messageFactory,
        Func<BehaviorContext<TState, TMessage>, TimeSpan> delayProvider,
        Action<BehaviorContext<TState, TMessage>, SendContext<TScheduled>>? configure = null)
        where TScheduled : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        ArgumentNullException.ThrowIfNull(delayProvider);
        Action<BehaviorContext<TState>, SendContext<TScheduled>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new ScheduleActivityStep<TState, TScheduled>(
            schedule,
            ctx => Task.FromResult(messageFactory((BehaviorContext<TState, TMessage>)ctx)),
            ctx => delayProvider((BehaviorContext<TState, TMessage>)ctx),
            adaptedConfigure));
        return this;
    }

    /// <summary>Asynchronously creates and schedules a future message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule.</param>
    /// <param name="messageFactory">Asynchronous factory creating the scheduled message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> ScheduleAsync<TScheduled>(
        SagaSchedule<TState, TScheduled> schedule,
        Func<BehaviorContext<TState, TMessage>, Task<TScheduled>> messageFactory,
        Action<BehaviorContext<TState, TMessage>, SendContext<TScheduled>>? configure = null)
        where TScheduled : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        Action<BehaviorContext<TState>, SendContext<TScheduled>>? adaptedConfigure = configure is null
            ? null
            : (ctx, sendCtx) => configure((BehaviorContext<TState, TMessage>)ctx, sendCtx);
        _steps.Add(new ScheduleActivityStep<TState, TScheduled>(
            schedule,
            ctx => messageFactory((BehaviorContext<TState, TMessage>)ctx),
            null,
            adaptedConfigure));
        return this;
    }

    /// <summary>Cancels any pending scheduled message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule to cancel.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Unschedule<TScheduled>(SagaSchedule<TState, TScheduled> schedule)
        where TScheduled : class
    {
        _steps.Add(new UnscheduleActivityStep<TState, TScheduled>(schedule));
        return this;
    }

    /// <summary>Transitions the saga instance to <paramref name="targetState"/>.</summary>
    /// <param name="targetState">The destination state.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> TransitionTo(SagaState targetState)
    {
        _steps.Add(new TransitionToActivityStep<TState>(targetState));
        return this;
    }

    /// <summary>Transitions the saga instance to the machine's final state.</summary>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Finalize()
    {
        _steps.Add(new FinalizeActivityStep<TState>());
        return this;
    }

    /// <summary>Conditionally executes <paramref name="then"/> when <paramref name="condition"/> evaluates to <see langword="true"/>.</summary>
    /// <param name="condition">Predicate evaluated against the typed context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> If(
        Func<BehaviorContext<TState, TMessage>, bool> condition,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> then)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        EventActivityBinder<TState, TMessage> thenBinder = then(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        _steps.Add(new ConditionalActivityStep<TState>(
            ctx => Task.FromResult(condition((BehaviorContext<TState, TMessage>)ctx)),
            [.. thenBinder.Steps],
            null));
        return this;
    }

    /// <summary>Conditionally executes <paramref name="then"/> or <paramref name="elseBranch"/> based on <paramref name="condition"/>.</summary>
    /// <param name="condition">Predicate evaluated against the typed context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <param name="elseBranch">Callback composing the false-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> IfElse(
        Func<BehaviorContext<TState, TMessage>, bool> condition,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> then,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> elseBranch)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        ArgumentNullException.ThrowIfNull(elseBranch);
        EventActivityBinder<TState, TMessage> thenBinder = then(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        EventActivityBinder<TState, TMessage> elseBinder = elseBranch(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        ArgumentNullException.ThrowIfNull(elseBinder);
        _steps.Add(new ConditionalActivityStep<TState>(
            ctx => Task.FromResult(condition((BehaviorContext<TState, TMessage>)ctx)),
            [.. thenBinder.Steps],
            [.. elseBinder.Steps]));
        return this;
    }

    /// <summary>Asynchronously evaluates <paramref name="condition"/> and executes <paramref name="then"/> when <see langword="true"/>.</summary>
    /// <param name="condition">Asynchronous predicate evaluated against the typed context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> IfAsync(
        Func<BehaviorContext<TState, TMessage>, Task<bool>> condition,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> then)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        EventActivityBinder<TState, TMessage> thenBinder = then(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        _steps.Add(new ConditionalActivityStep<TState>(
            ctx => condition((BehaviorContext<TState, TMessage>)ctx),
            [.. thenBinder.Steps],
            null));
        return this;
    }

    /// <summary>Asynchronously evaluates <paramref name="condition"/> and executes <paramref name="then"/> or <paramref name="elseBranch"/>.</summary>
    /// <param name="condition">Asynchronous predicate evaluated against the typed context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <param name="elseBranch">Callback composing the false-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> IfElseAsync(
        Func<BehaviorContext<TState, TMessage>, Task<bool>> condition,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> then,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> elseBranch)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        ArgumentNullException.ThrowIfNull(elseBranch);
        EventActivityBinder<TState, TMessage> thenBinder = then(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        EventActivityBinder<TState, TMessage> elseBinder = elseBranch(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        ArgumentNullException.ThrowIfNull(elseBinder);
        _steps.Add(new ConditionalActivityStep<TState>(
            ctx => condition((BehaviorContext<TState, TMessage>)ctx),
            [.. thenBinder.Steps],
            [.. elseBinder.Steps]));
        return this;
    }

    /// <summary>Branches execution based on the key produced by <paramref name="selector"/>.</summary>
    /// <typeparam name="TKey">The non-null key type.</typeparam>
    /// <param name="selector">Selector computing the branch key.</param>
    /// <param name="configure">Callback registering switch cases and an optional default branch.</param>
    /// <param name="comparer">Optional equality comparer for branch keys.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Switch<TKey>(
        Func<BehaviorContext<TState, TMessage>, TKey> selector,
        Action<ISwitchActivityConfigurator<TState, TMessage, TKey>> configure,
        IEqualityComparer<TKey>? comparer = null)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(selector);
        ArgumentNullException.ThrowIfNull(configure);
        var configurator = new SwitchActivityConfigurator<TState, TMessage, TKey>(_sagaEvent, comparer);
        configure(configurator);
        _steps.Add(configurator.Build(selector));
        return this;
    }

    /// <summary>
    /// Wraps preceding activities in this binder with a typed exception handler for <typeparamref name="TException"/>.
    /// <see cref="OutOfMemoryException"/>, active cancellation, and <c>SagaConcurrencyException</c> are never swallowed.
    /// </summary>
    /// <typeparam name="TException">The exception type to catch.</typeparam>
    /// <param name="configure">Callback composing the exception-handling pipeline.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Catch<TException>(
        Func<ExceptionActivityBinder<TState, TMessage, TException>, ExceptionActivityBinder<TState, TMessage, TException>> configure)
        where TException : Exception
    {
        ArgumentNullException.ThrowIfNull(configure);
        ExceptionActivityBinder<TState, TMessage, TException> configured =
            configure(new ExceptionActivityBinder<TState, TMessage, TException>());
        ArgumentNullException.ThrowIfNull(configured);

        List<ISagaActivityStep<TState>> guarded = [.. _steps];
        _steps.Clear();
        _steps.Add(new CatchActivityStep<TState, TMessage, TException>(guarded, [.. configured.Steps], configured.ShouldRethrow));
        return this;
    }

    /// <summary>Resolves and executes a DI-managed <see cref="ISagaActivity{TState, TMessage}"/> activity.</summary>
    /// <typeparam name="TActivity">The activity implementation type.</typeparam>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState, TMessage> Activity<TActivity>()
        where TActivity : class, ISagaActivity<TState, TMessage>
    {
        _steps.Add(new ResolveTypedActivityStep<TState, TMessage, TActivity>());
        return this;
    }
}
