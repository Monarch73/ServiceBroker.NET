using System.Linq.Expressions;
using System.Reflection;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Sagas.Activities;
using ServiceBroker.Net.Sagas.Configuration;
using ServiceBroker.Net.Sagas.Exceptions;

namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Base class for strongly typed, compile-time-generic saga state machines in ServiceBroker.NET.
/// Declare states, events, and schedules as properties and configure transitions inside the subclass constructor.
/// </summary>
/// <typeparam name="TState">The persisted saga state type implementing <see cref="ISagaState"/>.</typeparam>
public abstract class ServiceBrokerStateMachine<TState>
    where TState : class, ISagaState
{
    private const int MinCompositeEvents = 2;
    private const int MaxCompositeEvents = 31;

    private readonly Lock _compileLock = new();
    private readonly Dictionary<string, SagaState> _states = new(StringComparer.Ordinal);
    private readonly Dictionary<string, SagaEvent> _events = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ICompiledEventCorrelation> _correlations = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ICompiledSagaSchedule<TState>> _schedules = new(StringComparer.Ordinal);
    private readonly List<SagaEvent> _declaredScheduleEvents = [];
    private readonly List<string> _declaredScheduleNames = [];
    private readonly Dictionary<string, MutableStateBehavior> _behaviors = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<ISagaActivityStep<TState>>> _duringAnyHandlers = new(StringComparer.Ordinal);
    private readonly HashSet<string> _duringAnyIgnored = new(StringComparer.Ordinal);
    private readonly List<ISagaActivityStep<TState>> _whenEnterAnySteps = [];
    private readonly List<ISagaActivityStep<TState>> _whenLeaveAnySteps = [];
    private readonly List<ISagaActivityStep<TState>> _finallySteps = [];
    private readonly List<CompiledCompositeEvent<TState>> _compositeEvents = [];
    private readonly List<string> _declaredNonCompositeEventNames = [];

    private Func<TState, string>? _getCurrentState;
    private Action<TState, string>? _setCurrentState;
    private bool _completeWhenFinalized;
    private Func<TState, bool>? _isCompletedPredicate;
    private UnhandledEventBehavior _unhandledEventBehavior = UnhandledEventBehavior.Throw;
    private SagaStateMachineGraph<TState>? _compiledGraph;

    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerStateMachine{TState}"/> class
    /// and auto-initializes declared <see cref="SagaState"/>, <see cref="SagaEvent"/>,
    /// <see cref="SagaEvent{TMessage}"/>, and <see cref="SagaSchedule{TState, TMessage}"/> properties.
    /// </summary>
    protected ServiceBrokerStateMachine()
    {
        Initial = RegisterState(new SagaState("Initial"));
        Final = RegisterState(new SagaState("Final"));
        AutoInitializeDeclaredMembers();
    }

    /// <summary>
    /// Gets the built-in initial state assigned to newly created saga instances.
    /// </summary>
    public SagaState Initial { get; }

    /// <summary>
    /// Gets the built-in final state marking saga completion.
    /// </summary>
    public SagaState Final { get; }

    /// <summary>
    /// Gets the compiled immutable state-machine graph, compiling and validating eagerly on first access.
    /// </summary>
    internal SagaStateMachineGraph<TState> CompiledGraph
    {
        get
        {
            if (_compiledGraph is { } cached)
            {
                return cached;
            }

            lock (_compileLock)
            {
                return _compiledGraph ??= CompileAndValidateGraph();
            }
        }
    }

    /// <summary>
    /// Binds the saga state property storing the current state name.
    /// </summary>
    /// <param name="propertyExpression">Direct property access expression (for example, <c>x =&gt; x.CurrentState</c>).</param>
    protected void InstanceState(Expression<Func<TState, string>> propertyExpression)
    {
        EnsureNotCompiled();
        (_getCurrentState, _setCurrentState) =
            PropertyAccessorCompiler.CompileReadWrite(propertyExpression, nameof(InstanceState));
    }

    /// <summary>
    /// Explicitly ensures a declared <see cref="SagaState"/> property is initialized and registered.
    /// </summary>
    /// <param name="propertyExpression">Expression referencing the state property.</param>
    protected void State(Expression<Func<SagaState>> propertyExpression)
    {
        EnsureNotCompiled();
        PropertyInfo property = GetMemberProperty(propertyExpression, nameof(State));
        if (property.GetValue(this) is not SagaState state)
        {
            state = new SagaState(property.Name);
            property.SetValue(this, state);
        }

        RegisterState(state);
    }

    /// <summary>
    /// Declares correlation and missing-instance rules for a strongly typed message event.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type triggering the event.</typeparam>
    /// <param name="propertyExpression">Expression referencing the event property.</param>
    /// <param name="configure">Callback configuring correlation and missing-instance behavior.</param>
    protected void Event<TMessage>(
        Expression<Func<SagaEvent<TMessage>>> propertyExpression,
        Action<IEventCorrelationConfigurator<TState, TMessage>> configure)
        where TMessage : class
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(configure);

        PropertyInfo property = GetMemberProperty(propertyExpression, nameof(Event));
        if (property.GetValue(this) is not SagaEvent<TMessage> sagaEvent)
        {
            sagaEvent = new SagaEvent<TMessage>(property.Name);
            property.SetValue(this, sagaEvent);
        }

        RegisterEvent(sagaEvent);
        var configurator = new EventCorrelationConfigurator<TState, TMessage>(sagaEvent);
        configure(configurator);
        _correlations[sagaEvent.Name] = configurator.Build();
    }

    /// <summary>
    /// Explicitly ensures a non-generic <see cref="SagaEvent"/> property (such as a composite event) is initialized.
    /// </summary>
    /// <param name="propertyExpression">Expression referencing the event property.</param>
    protected void Event(Expression<Func<SagaEvent>> propertyExpression)
    {
        EnsureNotCompiled();
        PropertyInfo property = GetMemberProperty(propertyExpression, nameof(Event));
        if (property.GetValue(this) is not SagaEvent sagaEvent)
        {
            sagaEvent = new SagaEvent(property.Name);
            property.SetValue(this, sagaEvent);
        }

        RegisterEvent(sagaEvent);
    }

    /// <summary>
    /// Configures a declared <see cref="SagaSchedule{TState, TMessage}"/>, binding its token property and delivery options.
    /// </summary>
    /// <typeparam name="TMessage">The scheduled message contract type.</typeparam>
    /// <param name="propertyExpression">Expression referencing the schedule property.</param>
    /// <param name="tokenProperty">Direct property access expression for the saga's <see cref="Nullable{Guid}"/> token property.</param>
    /// <param name="configure">Optional callback customizing delay, routing, and receipt correlation.</param>
    protected void Schedule<TMessage>(
        Expression<Func<SagaSchedule<TState, TMessage>>> propertyExpression,
        Expression<Func<TState, Guid?>> tokenProperty,
        Action<ISagaScheduleConfigurator<TState, TMessage>>? configure = null)
        where TMessage : class
    {
        EnsureNotCompiled();
        PropertyInfo property = GetMemberProperty(propertyExpression, nameof(Schedule));
        if (property.GetValue(this) is not SagaSchedule<TState, TMessage> schedule)
        {
            schedule = new SagaSchedule<TState, TMessage>(property.Name);
            property.SetValue(this, schedule);
        }

        (Func<TState, Guid?> getter, Action<TState, Guid?> setter) =
            PropertyAccessorCompiler.CompileReadWrite(tokenProperty, $"{nameof(Schedule)}('{schedule.Name}').TokenProperty");
        schedule.GetTokenId = getter;
        schedule.SetTokenId = setter;

        var scheduleConfigurator = new SagaScheduleConfigurator<TState, TMessage>(schedule);
        configure?.Invoke(scheduleConfigurator);
        scheduleConfigurator.ApplyToSchedule();

        RegisterEvent(schedule.Received);
        var receivedConfigurator = new EventCorrelationConfigurator<TState, TMessage>(
            schedule.Received,
            defaultMissingPolicy: MissingInstancePolicy.Discard)
        {
            InsertOnInitial = false,
        };

        if (scheduleConfigurator.ReceivedConfigurator is { } customReceived)
        {
            customReceived(receivedConfigurator);
        }
        else
        {
            receivedConfigurator.CorrelateByContextId();
        }

        _correlations[schedule.Received.Name] = receivedConfigurator.Build();
        _schedules[schedule.Name] = new CompiledSagaSchedule<TState, TMessage>(schedule);
    }

    /// <summary>
    /// Declares a fork-join composite event triggered once all specified constituent events have occurred.
    /// </summary>
    /// <param name="propertyExpression">Expression referencing the composite <see cref="SagaEvent"/> property.</param>
    /// <param name="trackingProperty">Direct property access expression for the <see cref="int"/> bitmask property on <typeparamref name="TState"/>.</param>
    /// <param name="events">Constituent events (between 2 and 31 unique events).</param>
    protected void CompositeEvent(
        Expression<Func<SagaEvent>> propertyExpression,
        Expression<Func<TState, int>> trackingProperty,
        params ReadOnlySpan<SagaEvent> events) =>
        CompositeEvent(propertyExpression, trackingProperty, CompositeEventOptions.None, events);

    /// <summary>
    /// Declares a fork-join composite event triggered once all specified constituent events have occurred.
    /// </summary>
    /// <param name="propertyExpression">Expression referencing the composite <see cref="SagaEvent"/> property.</param>
    /// <param name="trackingProperty">Direct property access expression for the <see cref="int"/> bitmask property on <typeparamref name="TState"/>.</param>
    /// <param name="options">Flags controlling whether constituent events participate in the <see cref="Initial"/> state.</param>
    /// <param name="events">Constituent events (between 2 and 31 unique events).</param>
    protected void CompositeEvent(
        Expression<Func<SagaEvent>> propertyExpression,
        Expression<Func<TState, int>> trackingProperty,
        CompositeEventOptions options,
        params ReadOnlySpan<SagaEvent> events)
    {
        EnsureNotCompiled();
        if (events.Length is < MinCompositeEvents or > MaxCompositeEvents)
        {
            throw new ServiceBrokerConfigurationException(
                $"CompositeEvent on state machine '{GetType().Name}' must specify between {MinCompositeEvents} and {MaxCompositeEvents} constituent events (received {events.Length}).");
        }

        PropertyInfo property = GetMemberProperty(propertyExpression, nameof(CompositeEvent));
        if (property.GetValue(this) is not SagaEvent compositeEvent)
        {
            compositeEvent = new SagaEvent(property.Name);
            property.SetValue(this, compositeEvent);
        }

        compositeEvent.IsComposite = true;
        RegisterEvent(compositeEvent);

        (Func<TState, int> getFlags, Action<TState, int> setFlags) =
            PropertyAccessorCompiler.CompileReadWrite(trackingProperty, $"{nameof(CompositeEvent)}('{compositeEvent.Name}').TrackingProperty");

        var bitMasks = new Dictionary<string, int>(events.Length, StringComparer.Ordinal);
        int allBitsMask = 0;

        for (int i = 0; i < events.Length; i++)
        {
            SagaEvent constituent = events[i]
                ?? throw new ServiceBrokerConfigurationException(
                    $"CompositeEvent '{compositeEvent.Name}' on state machine '{GetType().Name}' contains a null constituent event at index {i}.");

            int bit = 1 << i;
            if (!bitMasks.TryAdd(constituent.Name, bit))
            {
                throw new ServiceBrokerConfigurationException(
                    $"CompositeEvent '{compositeEvent.Name}' on state machine '{GetType().Name}' specifies duplicate constituent event '{constituent.Name}'.");
            }

            RegisterEvent(constituent);
            allBitsMask |= bit;
        }

        _compositeEvents.Add(new CompiledCompositeEvent<TState>(
            compositeEvent,
            getFlags,
            setFlags,
            bitMasks,
            allBitsMask,
            options));
    }

    /// <summary>Registers event handlers executed when the saga is in the <see cref="Initial"/> state.</summary>
    /// <param name="binders">The event activity binders to attach.</param>
    protected void Initially(params ReadOnlySpan<IEventActivityBinder<TState>> binders) =>
        During(Initial, binders);

    /// <summary>Registers event handlers executed while the saga is in <paramref name="state"/>.</summary>
    /// <param name="state">The target state.</param>
    /// <param name="binders">The event activity binders to attach.</param>
    protected void During(SagaState state, params ReadOnlySpan<IEventActivityBinder<TState>> binders)
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(state);
        RegisterState(state);

        MutableStateBehavior behavior = GetOrCreateBehavior(state);
        for (int i = 0; i < binders.Length; i++)
        {
            ApplyBinder(behavior, binders[i]);
        }
    }

    /// <summary>Registers event handlers executed while the saga is in either <paramref name="state1"/> or <paramref name="state2"/>.</summary>
    /// <param name="state1">The first target state.</param>
    /// <param name="state2">The second target state.</param>
    /// <param name="binders">The event activity binders to attach.</param>
    protected void During(SagaState state1, SagaState state2, params ReadOnlySpan<IEventActivityBinder<TState>> binders)
    {
        During(state1, binders);
        During(state2, binders);
    }

    /// <summary>Registers event handlers executed while the saga is in any of the specified <paramref name="states"/>.</summary>
    /// <param name="states">The target states.</param>
    /// <param name="binders">The event activity binders to attach.</param>
    protected void During(SagaState[] states, params ReadOnlySpan<IEventActivityBinder<TState>> binders)
    {
        ArgumentNullException.ThrowIfNull(states);
        for (int i = 0; i < states.Length; i++)
        {
            During(states[i], binders);
        }
    }

    /// <summary>Registers event handlers or ignore rules active across all non-initial states.</summary>
    /// <param name="binders">The event activity binders to attach.</param>
    protected void DuringAny(params ReadOnlySpan<IEventActivityBinder<TState>> binders)
    {
        EnsureNotCompiled();
        for (int i = 0; i < binders.Length; i++)
        {
            IEventActivityBinder<TState> binder = binders[i]
                ?? throw new ServiceBrokerConfigurationException("Event binder cannot be null in DuringAny.");

            SagaEvent sagaEvent = binder.SagaEvent
                ?? throw new ServiceBrokerConfigurationException("Event binder passed to DuringAny must target a declared event.");
            RegisterEvent(sagaEvent);

            if (binder.IsIgnored)
            {
                _duringAnyIgnored.Add(sagaEvent.Name);
                continue;
            }

            if (!_duringAnyHandlers.TryGetValue(sagaEvent.Name, out List<ISagaActivityStep<TState>>? list))
            {
                list = [];
                _duringAnyHandlers[sagaEvent.Name] = list;
            }

            list.AddRange(ExtractSteps(binder));
        }
    }

    /// <summary>Starts an activity pipeline handling the strongly typed <paramref name="sagaEvent"/>.</summary>
    /// <typeparam name="TMessage">The message contract type.</typeparam>
    /// <param name="sagaEvent">The declared event.</param>
    /// <returns>A strongly typed event activity binder.</returns>
    protected EventActivityBinder<TState, TMessage> When<TMessage>(SagaEvent<TMessage> sagaEvent)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(sagaEvent);
        RegisterEvent(sagaEvent);
        return new EventActivityBinder<TState, TMessage>(sagaEvent);
    }

    /// <summary>Starts an untyped activity pipeline handling a declared event (such as a composite event).</summary>
    /// <param name="sagaEvent">The declared event.</param>
    /// <returns>An untyped event activity binder.</returns>
    protected EventActivityBinder<TState> When(SagaEvent sagaEvent)
    {
        ArgumentNullException.ThrowIfNull(sagaEvent);
        RegisterEvent(sagaEvent);
        return new EventActivityBinder<TState>(sagaEvent);
    }

    /// <summary>Creates a rule that ignores and acknowledges <paramref name="sagaEvent"/> in the enclosing state scope.</summary>
    /// <param name="sagaEvent">The event to ignore.</param>
    /// <returns>An ignore activity binder.</returns>
    protected EventActivityBinder<TState> Ignore(SagaEvent sagaEvent)
    {
        ArgumentNullException.ThrowIfNull(sagaEvent);
        RegisterEvent(sagaEvent);
        return new EventActivityBinder<TState>(sagaEvent, isIgnored: true);
    }

    /// <summary>Registers lifecycle activities executed whenever the saga transitions into <paramref name="state"/>.</summary>
    /// <param name="state">The state being entered.</param>
    /// <param name="configure">Callback composing the entry activities.</param>
    protected void WhenEnter(SagaState state, Func<EventActivityBinder<TState>, EventActivityBinder<TState>> configure)
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(configure);
        RegisterState(state);

        EventActivityBinder<TState> configured = configure(new EventActivityBinder<TState>());
        ArgumentNullException.ThrowIfNull(configured);
        GetOrCreateBehavior(state).WhenEnterSteps.AddRange(configured.Steps);
    }

    /// <summary>Registers lifecycle activities executed whenever the saga transitions out of <paramref name="state"/>.</summary>
    /// <param name="state">The state being left.</param>
    /// <param name="configure">Callback composing the exit activities.</param>
    protected void WhenLeave(SagaState state, Func<EventActivityBinder<TState>, EventActivityBinder<TState>> configure)
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(configure);
        RegisterState(state);

        EventActivityBinder<TState> configured = configure(new EventActivityBinder<TState>());
        ArgumentNullException.ThrowIfNull(configured);
        GetOrCreateBehavior(state).WhenLeaveSteps.AddRange(configured.Steps);
    }

    /// <summary>Registers lifecycle activities executed whenever the saga transitions into any state.</summary>
    /// <param name="configure">Callback composing the entry activities.</param>
    protected void WhenEnterAny(Func<EventActivityBinder<TState>, EventActivityBinder<TState>> configure)
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(configure);
        EventActivityBinder<TState> configured = configure(new EventActivityBinder<TState>());
        ArgumentNullException.ThrowIfNull(configured);
        _whenEnterAnySteps.AddRange(configured.Steps);
    }

    /// <summary>Registers lifecycle activities executed whenever the saga transitions out of any state.</summary>
    /// <param name="configure">Callback composing the exit activities.</param>
    protected void WhenLeaveAny(Func<EventActivityBinder<TState>, EventActivityBinder<TState>> configure)
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(configure);
        EventActivityBinder<TState> configured = configure(new EventActivityBinder<TState>());
        ArgumentNullException.ThrowIfNull(configured);
        _whenLeaveAnySteps.AddRange(configured.Steps);
    }

    /// <summary>Registers lifecycle activities executed when the saga transitions into the <see cref="Final"/> state.</summary>
    /// <param name="configure">Callback composing the finalization activities.</param>
    protected void Finally(Func<EventActivityBinder<TState>, EventActivityBinder<TState>> configure)
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(configure);
        EventActivityBinder<TState> configured = configure(new EventActivityBinder<TState>());
        ArgumentNullException.ThrowIfNull(configured);
        _finallySteps.AddRange(configured.Steps);
    }

    /// <summary>Configures the repository to delete the saga instance once it transitions to <see cref="Final"/>.</summary>
    protected void SetCompletedWhenFinalized()
    {
        EnsureNotCompiled();
        _completeWhenFinalized = true;
    }

    /// <summary>Configures a custom predicate determining when a persisted saga instance should be deleted after an event completes.</summary>
    /// <param name="predicate">Predicate returning <see langword="true"/> when the saga instance is complete.</param>
    protected void SetCompleted(Func<TState, bool> predicate)
    {
        EnsureNotCompiled();
        ArgumentNullException.ThrowIfNull(predicate);
        _isCompletedPredicate = predicate;
    }

    /// <summary>Configures the machine-level policy for events arriving in states without a matching handler.</summary>
    /// <param name="behavior">The unhandled-event policy (defaults to <see cref="UnhandledEventBehavior.Throw"/>).</param>
    protected void OnUnhandledEvent(UnhandledEventBehavior behavior)
    {
        EnsureNotCompiled();
        _unhandledEventBehavior = behavior;
    }

    private void AutoInitializeDeclaredMembers()
    {
        PropertyInfo[] properties = GetType().GetProperties(
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly);

        foreach (PropertyInfo property in properties)
        {
            if (property.GetIndexParameters().Length > 0 || !property.CanRead || !property.CanWrite)
            {
                continue;
            }

            if (property.Name is nameof(Initial) or nameof(Final))
            {
                continue;
            }

            Type propType = property.PropertyType;
            if (propType == typeof(SagaState))
            {
                var state = new SagaState(property.Name);
                property.SetValue(this, state);
                RegisterState(state);
            }
            else if (propType == typeof(SagaEvent))
            {
                var sagaEvent = new SagaEvent(property.Name);
                property.SetValue(this, sagaEvent);
                RegisterEvent(sagaEvent);
            }
            else if (propType.IsGenericType && propType.GetGenericTypeDefinition() == typeof(SagaEvent<>))
            {
                var sagaEvent = (SagaEvent)Activator.CreateInstance(propType, property.Name)!;
                property.SetValue(this, sagaEvent);
                RegisterEvent(sagaEvent);
                _declaredNonCompositeEventNames.Add(sagaEvent.Name);
            }
            else if (propType.IsGenericType && propType.GetGenericTypeDefinition() == typeof(SagaSchedule<,>))
            {
                object schedule = Activator.CreateInstance(propType, property.Name)!;
                property.SetValue(this, schedule);
                _declaredScheduleNames.Add(property.Name);
                if (propType.GetProperty(nameof(SagaSchedule<TState, object>.Received))?.GetValue(schedule) is SagaEvent receivedEvent)
                {
                    _declaredScheduleEvents.Add(receivedEvent);
                    RegisterEvent(receivedEvent);
                }
            }
        }
    }

    private SagaStateMachineGraph<TState> CompileAndValidateGraph()
    {
        string machineName = GetType().Name;

        if (_getCurrentState is null || _setCurrentState is null)
        {
            throw new ServiceBrokerConfigurationException(
                $"State machine '{machineName}' must call InstanceState(...) in its constructor.");
        }

        // Validate all declared schedules were configured via Schedule(...).
        foreach (string scheduleName in _declaredScheduleNames)
        {
            if (!_schedules.ContainsKey(scheduleName))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Declared schedule '{scheduleName}' on state machine '{machineName}' was not configured using Schedule(...).");
            }
        }

        // Validate all declared generic events have correlation rules.
        foreach (string eventName in _declaredNonCompositeEventNames)
        {
            if (_events.TryGetValue(eventName, out SagaEvent? sagaEvent)
                && !sagaEvent.IsComposite
                && !_correlations.ContainsKey(eventName))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Declared event '{eventName}' on state machine '{machineName}' must configure correlation using Event(...).");
            }
        }

        // Validate all schedule receipt events have correlation rules.
        foreach (SagaEvent receivedEvent in _declaredScheduleEvents)
        {
            if (!_correlations.ContainsKey(receivedEvent.Name))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Schedule receipt event '{receivedEvent.Name}' on state machine '{machineName}' is missing correlation configuration.");
            }
        }

        // Validate no duplicate CLR message types across distinct events.
        var eventsByMessageType = new Dictionary<Type, SagaEvent>();
        foreach (ICompiledEventCorrelation correlation in _correlations.Values)
        {
            if (eventsByMessageType.TryGetValue(correlation.MessageType, out SagaEvent? existing)
                && !StringComparer.Ordinal.Equals(existing.Name, correlation.Event.Name))
            {
                throw new ServiceBrokerConfigurationException(
                    $"State machine '{machineName}' binds duplicate message type '{correlation.MessageType.FullName}' to both '{existing.Name}' and '{correlation.Event.Name}'.");
            }

            eventsByMessageType[correlation.MessageType] = correlation.Event;
        }

        // Validate parameterless constructor exists when any initial insertable event omits SetSagaFactory.
        bool hasDefaultConstructor = typeof(TState).GetConstructor(Type.EmptyTypes) is not null;
        if (!hasDefaultConstructor && _behaviors.TryGetValue(Initial.Name, out MutableStateBehavior? initialBehavior))
        {
            foreach (string initialEventName in initialBehavior.EventHandlers.Keys)
            {
                if (_correlations.TryGetValue(initialEventName, out ICompiledEventCorrelation? corr)
                    && corr.InsertOnInitial
                    && !corr.HasSagaFactory)
                {
                    throw new ServiceBrokerConfigurationException(
                        $"State type '{typeof(TState).Name}' lacks a public parameterless constructor, so initial event '{initialEventName}' on state machine '{machineName}' must configure SetSagaFactory(...).");
                }
            }
        }

        var compiledBehaviors = new Dictionary<string, CompiledStateBehavior<TState>>(_behaviors.Count, StringComparer.Ordinal);
        foreach ((string stateName, MutableStateBehavior mutable) in _behaviors)
        {
            var handlers = new Dictionary<string, IReadOnlyList<ISagaActivityStep<TState>>>(
                mutable.EventHandlers.Count,
                StringComparer.Ordinal);
            foreach ((string evtName, List<ISagaActivityStep<TState>> steps) in mutable.EventHandlers)
            {
                handlers[evtName] = [.. steps];
            }

            compiledBehaviors[stateName] = new CompiledStateBehavior<TState>(
                mutable.State,
                handlers,
                new HashSet<string>(mutable.IgnoredEvents, StringComparer.Ordinal),
                [.. mutable.WhenEnterSteps],
                [.. mutable.WhenLeaveSteps]);
        }

        var compiledDuringAny = new Dictionary<string, IReadOnlyList<ISagaActivityStep<TState>>>(
            _duringAnyHandlers.Count,
            StringComparer.Ordinal);
        foreach ((string evtName, List<ISagaActivityStep<TState>> steps) in _duringAnyHandlers)
        {
            compiledDuringAny[evtName] = [.. steps];
        }

        return new SagaStateMachineGraph<TState>
        {
            MachineName = machineName,
            StateMachineType = GetType(),
            InitialState = Initial,
            FinalState = Final,
            GetCurrentState = _getCurrentState,
            SetCurrentState = _setCurrentState,
            States = new Dictionary<string, SagaState>(_states, StringComparer.Ordinal),
            Events = new Dictionary<string, SagaEvent>(_events, StringComparer.Ordinal),
            EventsByMessageType = eventsByMessageType,
            CorrelationsByEventName = new Dictionary<string, ICompiledEventCorrelation>(_correlations, StringComparer.Ordinal),
            SchedulesByName = new Dictionary<string, ICompiledSagaSchedule<TState>>(_schedules, StringComparer.Ordinal),
            BehaviorsByStateName = compiledBehaviors,
            DuringAnyHandlers = compiledDuringAny,
            DuringAnyIgnoredEvents = new HashSet<string>(_duringAnyIgnored, StringComparer.Ordinal),
            WhenEnterAnySteps = [.. _whenEnterAnySteps],
            WhenLeaveAnySteps = [.. _whenLeaveAnySteps],
            FinallySteps = [.. _finallySteps],
            CompositeEvents = [.. _compositeEvents],
            HasDefaultConstructor = hasDefaultConstructor,
            CompleteWhenFinalized = _completeWhenFinalized,
            IsCompletedPredicate = _isCompletedPredicate,
            UnhandledEventBehavior = _unhandledEventBehavior,
        };
    }

    private SagaState RegisterState(SagaState state)
    {
        if (!_states.ContainsKey(state.Name))
        {
            _states[state.Name] = state;
        }

        return state;
    }

    private void RegisterEvent(SagaEvent sagaEvent)
    {
        if (!_events.ContainsKey(sagaEvent.Name))
        {
            _events[sagaEvent.Name] = sagaEvent;
        }
    }

    private MutableStateBehavior GetOrCreateBehavior(SagaState state)
    {
        if (!_behaviors.TryGetValue(state.Name, out MutableStateBehavior? behavior))
        {
            behavior = new MutableStateBehavior(state);
            _behaviors[state.Name] = behavior;
        }

        return behavior;
    }

    private void ApplyBinder(MutableStateBehavior behavior, IEventActivityBinder<TState> binder)
    {
        if (binder is null)
        {
            throw new ServiceBrokerConfigurationException("Event activity binder cannot be null.");
        }

        SagaEvent sagaEvent = binder.SagaEvent
            ?? throw new ServiceBrokerConfigurationException("Event activity binder must target a declared event.");
        RegisterEvent(sagaEvent);

        if (binder.IsIgnored)
        {
            behavior.IgnoredEvents.Add(sagaEvent.Name);
            return;
        }

        if (!behavior.EventHandlers.TryGetValue(sagaEvent.Name, out List<ISagaActivityStep<TState>>? list))
        {
            list = [];
            behavior.EventHandlers[sagaEvent.Name] = list;
        }

        list.AddRange(ExtractSteps(binder));
    }

    private static IReadOnlyList<ISagaActivityStep<TState>> ExtractSteps(IEventActivityBinder<TState> binder) =>
        binder is IActivityStepSource<TState> source
            ? source.Steps
            : throw new ServiceBrokerConfigurationException(
                $"Unsupported activity binder type '{binder.GetType().FullName}'.");

    private void EnsureNotCompiled()
    {
        if (_compiledGraph is not null)
        {
            throw new InvalidOperationException(
                $"State machine '{GetType().Name}' has already been compiled and cannot be modified.");
        }
    }

    private static PropertyInfo GetMemberProperty<TMember>(Expression<Func<TMember>> propertyExpression, string callerName)
    {
        ArgumentNullException.ThrowIfNull(propertyExpression);

        if (propertyExpression.Body is not MemberExpression { Member: PropertyInfo property })
        {
            throw new SagaCorrelationException(
                $"{callerName} must specify a property access expression (for example, () => PropertyName).");
        }

        return property;
    }

    private sealed class MutableStateBehavior(SagaState state)
    {
        public SagaState State { get; } = state;

        public Dictionary<string, List<ISagaActivityStep<TState>>> EventHandlers { get; } = new(StringComparer.Ordinal);

        public HashSet<string> IgnoredEvents { get; } = new(StringComparer.Ordinal);

        public List<ISagaActivityStep<TState>> WhenEnterSteps { get; } = [];

        public List<ISagaActivityStep<TState>> WhenLeaveSteps { get; } = [];
    }
}
