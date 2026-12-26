using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Fluent builder for composing untyped saga lifecycle and transition activity pipelines.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public sealed class EventActivityBinder<TState> : IEventActivityBinder<TState>, IActivityStepSource<TState>
    where TState : class, ISagaState
{
    private readonly List<ISagaActivityStep<TState>> _steps = [];

    /// <summary>
    /// Initializes a new instance of the <see cref="EventActivityBinder{TState}"/> class.
    /// </summary>
    /// <param name="sagaEvent">The optional event associated with this pipeline.</param>
    /// <param name="isIgnored"><see langword="true"/> when this binder marks an ignored event.</param>
    internal EventActivityBinder(SagaEvent? sagaEvent = null, bool isIgnored = false)
    {
        SagaEvent = sagaEvent;
        IsIgnored = isIgnored;
    }

    /// <inheritdoc />
    public SagaEvent? SagaEvent { get; }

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
    public EventActivityBinder<TState> Then(Action<BehaviorContext<TState>> action)
    {
        _steps.Add(new ActionActivityStep<TState>(action));
        return this;
    }

    /// <summary>Appends an asynchronous activity callback.</summary>
    /// <param name="action">The asynchronous callback to invoke.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> ThenAsync(Func<BehaviorContext<TState>, Task> action)
    {
        _steps.Add(new AsyncActionActivityStep<TState>(action));
        return this;
    }

    /// <summary>Publishes an event message created synchronously from the saga context.</summary>
    /// <typeparam name="TEvent">The event contract type.</typeparam>
    /// <param name="messageFactory">Factory creating the event message.</param>
    /// <param name="configure">Optional outgoing publish metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Publish<TEvent>(
        Func<BehaviorContext<TState>, TEvent> messageFactory,
        Action<BehaviorContext<TState>, PublishContext<TEvent>>? configure = null)
        where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        _steps.Add(new PublishActivityStep<TState, TEvent>(ctx => Task.FromResult(messageFactory(ctx)), configure));
        return this;
    }

    /// <summary>Publishes an event message created asynchronously from the saga context.</summary>
    /// <typeparam name="TEvent">The event contract type.</typeparam>
    /// <param name="messageFactory">Asynchronous factory creating the event message.</param>
    /// <param name="configure">Optional outgoing publish metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> PublishAsync<TEvent>(
        Func<BehaviorContext<TState>, Task<TEvent>> messageFactory,
        Action<BehaviorContext<TState>, PublishContext<TEvent>>? configure = null)
        where TEvent : class
    {
        _steps.Add(new PublishActivityStep<TState, TEvent>(messageFactory, configure));
        return this;
    }

    /// <summary>Sends a command point-to-point to <paramref name="endpointName"/>.</summary>
    /// <typeparam name="TCommand">The command contract type.</typeparam>
    /// <param name="endpointName">The destination receive endpoint name.</param>
    /// <param name="messageFactory">Factory creating the command message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Send<TCommand>(
        string endpointName,
        Func<BehaviorContext<TState>, TCommand> messageFactory,
        Action<BehaviorContext<TState>, SendContext<TCommand>>? configure = null)
        where TCommand : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(messageFactory);
        _steps.Add(new SendActivityStep<TState, TCommand>(_ => endpointName, ctx => Task.FromResult(messageFactory(ctx)), configure));
        return this;
    }

    /// <summary>Sends a command point-to-point to a dynamically resolved destination endpoint.</summary>
    /// <typeparam name="TCommand">The command contract type.</typeparam>
    /// <param name="endpointFactory">Selector returning the destination receive endpoint name.</param>
    /// <param name="messageFactory">Factory creating the command message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Send<TCommand>(
        Func<BehaviorContext<TState>, string> endpointFactory,
        Func<BehaviorContext<TState>, TCommand> messageFactory,
        Action<BehaviorContext<TState>, SendContext<TCommand>>? configure = null)
        where TCommand : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        _steps.Add(new SendActivityStep<TState, TCommand>(endpointFactory, ctx => Task.FromResult(messageFactory(ctx)), configure));
        return this;
    }

    /// <summary>Asynchronously creates and sends a command point-to-point to <paramref name="endpointName"/>.</summary>
    /// <typeparam name="TCommand">The command contract type.</typeparam>
    /// <param name="endpointName">The destination receive endpoint name.</param>
    /// <param name="messageFactory">Asynchronous factory creating the command message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> SendAsync<TCommand>(
        string endpointName,
        Func<BehaviorContext<TState>, Task<TCommand>> messageFactory,
        Action<BehaviorContext<TState>, SendContext<TCommand>>? configure = null)
        where TCommand : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        _steps.Add(new SendActivityStep<TState, TCommand>(_ => endpointName, messageFactory, configure));
        return this;
    }

    /// <summary>Responds directly to the caller of the triggering request message.</summary>
    /// <typeparam name="TResponse">The response contract type.</typeparam>
    /// <param name="responseFactory">Factory creating the response message.</param>
    /// <param name="configure">Optional outgoing response metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Respond<TResponse>(
        Func<BehaviorContext<TState>, TResponse> responseFactory,
        Action<BehaviorContext<TState>, SendContext<TResponse>>? configure = null)
        where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(responseFactory);
        _steps.Add(new RespondActivityStep<TState, TResponse>(ctx => Task.FromResult(responseFactory(ctx)), configure));
        return this;
    }

    /// <summary>Asynchronously creates and sends a response to the triggering request message.</summary>
    /// <typeparam name="TResponse">The response contract type.</typeparam>
    /// <param name="responseFactory">Asynchronous factory creating the response message.</param>
    /// <param name="configure">Optional outgoing response metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> RespondAsync<TResponse>(
        Func<BehaviorContext<TState>, Task<TResponse>> responseFactory,
        Action<BehaviorContext<TState>, SendContext<TResponse>>? configure = null)
        where TResponse : class
    {
        _steps.Add(new RespondActivityStep<TState, TResponse>(responseFactory, configure));
        return this;
    }

    /// <summary>Schedules a future message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule.</param>
    /// <param name="messageFactory">Factory creating the scheduled message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Schedule<TScheduled>(
        SagaSchedule<TState, TScheduled> schedule,
        Func<BehaviorContext<TState>, TScheduled> messageFactory,
        Action<BehaviorContext<TState>, SendContext<TScheduled>>? configure = null)
        where TScheduled : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        _steps.Add(new ScheduleActivityStep<TState, TScheduled>(schedule, ctx => Task.FromResult(messageFactory(ctx)), null, configure));
        return this;
    }

    /// <summary>Schedules a future message with a dynamic per-instance delay override.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule.</param>
    /// <param name="messageFactory">Factory creating the scheduled message.</param>
    /// <param name="delayProvider">Selector computing the delay relative to now.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Schedule<TScheduled>(
        SagaSchedule<TState, TScheduled> schedule,
        Func<BehaviorContext<TState>, TScheduled> messageFactory,
        Func<BehaviorContext<TState>, TimeSpan> delayProvider,
        Action<BehaviorContext<TState>, SendContext<TScheduled>>? configure = null)
        where TScheduled : class
    {
        ArgumentNullException.ThrowIfNull(messageFactory);
        ArgumentNullException.ThrowIfNull(delayProvider);
        _steps.Add(new ScheduleActivityStep<TState, TScheduled>(schedule, ctx => Task.FromResult(messageFactory(ctx)), ctx => delayProvider(ctx), configure));
        return this;
    }

    /// <summary>Asynchronously creates and schedules a future message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule.</param>
    /// <param name="messageFactory">Asynchronous factory creating the scheduled message.</param>
    /// <param name="configure">Optional outgoing send metadata callback.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> ScheduleAsync<TScheduled>(
        SagaSchedule<TState, TScheduled> schedule,
        Func<BehaviorContext<TState>, Task<TScheduled>> messageFactory,
        Action<BehaviorContext<TState>, SendContext<TScheduled>>? configure = null)
        where TScheduled : class
    {
        _steps.Add(new ScheduleActivityStep<TState, TScheduled>(schedule, messageFactory, null, configure));
        return this;
    }

    /// <summary>Cancels any pending scheduled message associated with <paramref name="schedule"/>.</summary>
    /// <typeparam name="TScheduled">The scheduled message contract type.</typeparam>
    /// <param name="schedule">The declared saga schedule to cancel.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Unschedule<TScheduled>(SagaSchedule<TState, TScheduled> schedule)
        where TScheduled : class
    {
        _steps.Add(new UnscheduleActivityStep<TState, TScheduled>(schedule));
        return this;
    }

    /// <summary>Transitions the saga instance to <paramref name="targetState"/>.</summary>
    /// <param name="targetState">The destination state.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> TransitionTo(SagaState targetState)
    {
        _steps.Add(new TransitionToActivityStep<TState>(targetState));
        return this;
    }

    /// <summary>Transitions the saga instance to the machine's final state.</summary>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Finalize()
    {
        _steps.Add(new FinalizeActivityStep<TState>());
        return this;
    }

    /// <summary>Conditionally executes <paramref name="then"/> when <paramref name="condition"/> evaluates to <see langword="true"/>.</summary>
    /// <param name="condition">Predicate evaluated against the current context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> If(
        Func<BehaviorContext<TState>, bool> condition,
        Func<EventActivityBinder<TState>, EventActivityBinder<TState>> then)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        EventActivityBinder<TState> thenBinder = then(new EventActivityBinder<TState>(SagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        _steps.Add(new ConditionalActivityStep<TState>(ctx => Task.FromResult(condition(ctx)), [.. thenBinder.Steps], null));
        return this;
    }

    /// <summary>Conditionally executes <paramref name="then"/> or <paramref name="elseBranch"/> based on <paramref name="condition"/>.</summary>
    /// <param name="condition">Predicate evaluated against the current context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <param name="elseBranch">Callback composing the false-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> IfElse(
        Func<BehaviorContext<TState>, bool> condition,
        Func<EventActivityBinder<TState>, EventActivityBinder<TState>> then,
        Func<EventActivityBinder<TState>, EventActivityBinder<TState>> elseBranch)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        ArgumentNullException.ThrowIfNull(elseBranch);
        EventActivityBinder<TState> thenBinder = then(new EventActivityBinder<TState>(SagaEvent));
        EventActivityBinder<TState> elseBinder = elseBranch(new EventActivityBinder<TState>(SagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        ArgumentNullException.ThrowIfNull(elseBinder);
        _steps.Add(new ConditionalActivityStep<TState>(ctx => Task.FromResult(condition(ctx)), [.. thenBinder.Steps], [.. elseBinder.Steps]));
        return this;
    }

    /// <summary>Asynchronously evaluates <paramref name="condition"/> and executes <paramref name="then"/> when <see langword="true"/>.</summary>
    /// <param name="condition">Asynchronous predicate evaluated against the current context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> IfAsync(
        Func<BehaviorContext<TState>, Task<bool>> condition,
        Func<EventActivityBinder<TState>, EventActivityBinder<TState>> then)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        EventActivityBinder<TState> thenBinder = then(new EventActivityBinder<TState>(SagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        _steps.Add(new ConditionalActivityStep<TState>(condition, [.. thenBinder.Steps], null));
        return this;
    }

    /// <summary>Asynchronously evaluates <paramref name="condition"/> and executes <paramref name="then"/> or <paramref name="elseBranch"/>.</summary>
    /// <param name="condition">Asynchronous predicate evaluated against the current context.</param>
    /// <param name="then">Callback composing the true-branch activities.</param>
    /// <param name="elseBranch">Callback composing the false-branch activities.</param>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> IfElseAsync(
        Func<BehaviorContext<TState>, Task<bool>> condition,
        Func<EventActivityBinder<TState>, EventActivityBinder<TState>> then,
        Func<EventActivityBinder<TState>, EventActivityBinder<TState>> elseBranch)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(then);
        ArgumentNullException.ThrowIfNull(elseBranch);
        EventActivityBinder<TState> thenBinder = then(new EventActivityBinder<TState>(SagaEvent));
        EventActivityBinder<TState> elseBinder = elseBranch(new EventActivityBinder<TState>(SagaEvent));
        ArgumentNullException.ThrowIfNull(thenBinder);
        ArgumentNullException.ThrowIfNull(elseBinder);
        _steps.Add(new ConditionalActivityStep<TState>(condition, [.. thenBinder.Steps], [.. elseBinder.Steps]));
        return this;
    }

    /// <summary>Resolves and executes a DI-managed <see cref="ISagaActivity{TState}"/> activity.</summary>
    /// <typeparam name="TActivity">The activity implementation type.</typeparam>
    /// <returns>The updated binder.</returns>
    public EventActivityBinder<TState> Activity<TActivity>()
        where TActivity : class, ISagaActivity<TState>
    {
        _steps.Add(new ResolveActivityStep<TState, TActivity>());
        return this;
    }
}
