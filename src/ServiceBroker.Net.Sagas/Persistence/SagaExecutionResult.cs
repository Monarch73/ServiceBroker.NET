namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Outcome produced by executing a saga event behavior inside an <see cref="ISagaRepository{TState}"/>.
/// </summary>
public sealed class SagaExecutionResult
{
    /// <summary>
    /// Gets a value indicating whether a matching saga instance was found or newly created.
    /// </summary>
    public bool Found { get; init; } = true;

    /// <summary>
    /// Gets a value indicating whether the repository should persist the mutated saga state.
    /// </summary>
    public bool ShouldPersist { get; init; }

    /// <summary>
    /// Gets a value indicating whether the repository should delete (or skip inserting) the saga instance.
    /// </summary>
    public bool ShouldDelete { get; init; }

    /// <summary>
    /// Gets a value indicating whether a new saga instance was created during this dispatch.
    /// </summary>
    public bool WasCreated { get; init; }

    /// <summary>
    /// Gets the saga state name before event execution.
    /// </summary>
    public string? FromState { get; init; }

    /// <summary>
    /// Gets the saga state name after event execution.
    /// </summary>
    public string? ToState { get; init; }

    /// <summary>
    /// Gets a value indicating whether the saga reached its final state during this dispatch.
    /// </summary>
    public bool IsFinalized { get; init; }

    /// <summary>
    /// Gets a value indicating whether the event was explicitly or implicitly ignored without mutation.
    /// </summary>
    public bool WasIgnored { get; init; }

    /// <summary>
    /// Gets a value indicating whether a scheduled message was discarded due to a stale token mismatch.
    /// </summary>
    public bool IsStaleSchedule { get; init; }

    /// <summary>
    /// Gets the correlation identifier of the resolved saga instance, when known.
    /// </summary>
    public Guid? CorrelationId { get; init; }

    /// <summary>
    /// Creates a result indicating no saga instance matched and creation was not permitted.
    /// </summary>
    public static SagaExecutionResult NotFound() => new()
    {
        Found = false,
        ShouldPersist = false,
    };

    /// <summary>
    /// Creates a result indicating an event was ignored without persisting any change.
    /// </summary>
    /// <param name="currentState">The saga's unchanged state name.</param>
    /// <param name="correlationId">The saga's correlation identifier.</param>
    public static SagaExecutionResult Ignored(string currentState, Guid correlationId) => new()
    {
        Found = true,
        ShouldPersist = false,
        WasIgnored = true,
        FromState = currentState,
        ToState = currentState,
        CorrelationId = correlationId,
    };

    /// <summary>
    /// Creates a result indicating a stale scheduled message was discarded safely.
    /// </summary>
    /// <param name="currentState">The saga's unchanged state name.</param>
    /// <param name="correlationId">The saga's correlation identifier.</param>
    public static SagaExecutionResult StaleSchedule(string currentState, Guid correlationId) => new()
    {
        Found = true,
        ShouldPersist = false,
        IsStaleSchedule = true,
        FromState = currentState,
        ToState = currentState,
        CorrelationId = correlationId,
    };
}
