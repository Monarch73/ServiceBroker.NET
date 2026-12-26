using System.Linq.Expressions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Sagas.Exceptions;

namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Describes how an incoming message correlates to, and optionally initializes, a saga instance.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The incoming message contract type.</typeparam>
public sealed class SagaCorrelationPlan<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Gets the logical state machine name.
    /// </summary>
    public required string MachineName { get; init; }

    /// <summary>
    /// Gets the logical saga event name.
    /// </summary>
    public required string EventName { get; init; }

    /// <summary>
    /// Gets a value indicating whether correlation uses <see cref="ISagaState.CorrelationId"/> directly
    /// rather than a predicate expression.
    /// </summary>
    public required bool UsesCorrelationId { get; init; }

    /// <summary>
    /// Gets the correlation ID selector used when <see cref="UsesCorrelationId"/> is <see langword="true"/>.
    /// </summary>
    public Func<ConsumeContext<TMessage>, Guid>? CorrelationIdSelector { get; init; }

    /// <summary>
    /// Gets the SQL-translatable parameterized predicate factory used when <see cref="UsesCorrelationId"/> is <see langword="false"/>.
    /// Returning <see langword="null"/> indicates that no correlation key was present and the instance should be treated as missing.
    /// </summary>
    public Func<ConsumeContext<TMessage>, Expression<Func<TState, bool>>?>? PredicateFactory { get; init; }

    /// <summary>
    /// Gets the cached compiled predicate delegate used by in-memory repositories when <see cref="UsesCorrelationId"/> is <see langword="false"/>.
    /// </summary>
    public Func<TState, ConsumeContext<TMessage>, bool>? InMemoryPredicate { get; init; }

    /// <summary>
    /// Gets the optional factory selecting the new instance's <see cref="ISagaState.CorrelationId"/> when correlating by expression.
    /// </summary>
    public Func<ConsumeContext<TMessage>, Guid>? SelectId { get; init; }

    /// <summary>
    /// Gets the optional custom factory constructing a new saga instance on initial creation.
    /// </summary>
    public Func<ConsumeContext<TMessage>, TState>? SagaFactory { get; init; }

    /// <summary>
    /// Gets the machine's initial state name assigned to newly created instances.
    /// </summary>
    public required string InitialStateName { get; init; }

    /// <summary>
    /// Gets the compiled setter assigning the saga's current state property.
    /// </summary>
    public required Action<TState, string> SetCurrentState { get; init; }

    /// <summary>
    /// Gets a value indicating whether missing instances may be inserted when the event is handled in the initial state.
    /// </summary>
    public required bool InsertOnInitial { get; init; }

    /// <summary>
    /// Gets a value indicating whether this event can initiate a brand-new saga instance.
    /// </summary>
    public required bool CanCreateInstance { get; init; }

    /// <summary>
    /// Evaluates <see cref="CorrelationIdSelector"/> and rejects <see cref="Guid.Empty"/>.
    /// </summary>
    /// <param name="context">The active message consume context.</param>
    /// <returns>The resolved non-empty correlation identifier.</returns>
    public Guid ResolveCorrelationId(ConsumeContext<TMessage> context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (CorrelationIdSelector is null)
        {
            throw new SagaCorrelationException(
                $"Event '{EventName}' on state machine '{MachineName}' does not define a CorrelationId selector.");
        }

        Guid correlationId = CorrelationIdSelector(context);
        if (correlationId == Guid.Empty)
        {
            throw new SagaCorrelationException(
                $"Event '{EventName}' on state machine '{MachineName}' resolved Guid.Empty for CorrelationId.");
        }

        return correlationId;
    }

    /// <summary>
    /// Resolves the identifier to assign when creating a new saga instance.
    /// </summary>
    /// <param name="context">The active message consume context.</param>
    /// <param name="existingCorrelationId">The correlation identifier resolved for <see cref="UsesCorrelationId"/> mode, if any.</param>
    /// <returns>The non-empty identifier to assign to the new saga instance.</returns>
    public Guid ResolveNewInstanceId(ConsumeContext<TMessage> context, Guid? existingCorrelationId = null)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (existingCorrelationId is { } id)
        {
            if (id == Guid.Empty)
            {
                throw new SagaCorrelationException(
                    $"Event '{EventName}' on state machine '{MachineName}' resolved Guid.Empty for new saga CorrelationId.");
            }

            return id;
        }

        if (SelectId is not null)
        {
            Guid selected = SelectId(context);
            if (selected == Guid.Empty)
            {
                throw new SagaCorrelationException(
                    $"SelectId for event '{EventName}' on state machine '{MachineName}' returned Guid.Empty.");
            }

            return selected;
        }

        return Guid.CreateVersion7();
    }

    /// <summary>
    /// Instantiates a new saga instance initialized with <paramref name="correlationId"/> and <see cref="InitialStateName"/>.
    /// </summary>
    /// <param name="context">The active message consume context.</param>
    /// <param name="correlationId">The non-empty correlation identifier assigned to the instance.</param>
    /// <returns>The newly created saga state instance.</returns>
    public TState CreateInstance(ConsumeContext<TMessage> context, Guid correlationId)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (correlationId == Guid.Empty)
        {
            throw new SagaCorrelationException(
                $"Cannot create saga instance for event '{EventName}' on state machine '{MachineName}' with Guid.Empty.");
        }

        TState instance = SagaFactory is not null
            ? SagaFactory(context)
            : Activator.CreateInstance<TState>();

        ArgumentNullException.ThrowIfNull(instance);

        instance.CorrelationId = correlationId;
        SetCurrentState(instance, InitialStateName);
        return instance;
    }
}
