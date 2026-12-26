namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Declares a durable scheduled message (such as a timeout or reminder) owned by a
/// <see cref="ServiceBrokerStateMachine{TState}"/>.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The scheduled message contract type.</typeparam>
public sealed class SagaSchedule<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaSchedule{TState, TMessage}"/> class.
    /// </summary>
    /// <param name="name">The non-empty schedule name.</param>
    public SagaSchedule(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
        Received = new SagaEvent<TMessage>($"{name}.Received")
        {
            ScheduleName = name,
        };
    }

    /// <summary>
    /// Gets the logical name of this schedule.
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// Gets the event raised when the scheduled message is delivered back to the saga.
    /// </summary>
    public SagaEvent<TMessage> Received { get; }

    /// <summary>
    /// Gets the static default delay applied when scheduling without an explicit delay override.
    /// </summary>
    public TimeSpan? Delay { get; internal set; }

    /// <summary>
    /// Gets the dynamic delay provider evaluated against the saga state when scheduling.
    /// </summary>
    internal Func<BehaviorContext<TState>, TimeSpan>? DelayProvider { get; set; }

    /// <summary>
    /// Gets a value indicating whether scheduled messages are published rather than sent point-to-point
    /// to the saga's own endpoint. Defaults to <see langword="false"/>.
    /// </summary>
    public bool UsePublish { get; internal set; }

    /// <summary>
    /// Gets the optional explicit destination endpoint overriding the saga's own endpoint when
    /// <see cref="UsePublish"/> is <see langword="false"/>.
    /// </summary>
    public string? DestinationEndpoint { get; internal set; }

    /// <summary>
    /// Gets a value indicating whether scheduled messages set <c>PartitionKey</c> to the saga's
    /// <see cref="ISagaState.CorrelationId"/>. Defaults to <see langword="true"/>.
    /// </summary>
    public bool UsePartitionKey { get; internal set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether <c>Schedule(...)</c> has configured this schedule.
    /// </summary>
    internal bool IsConfigured { get; set; }

    /// <summary>
    /// Gets or sets the compiled getter reading the saga's <see cref="Nullable{Guid}"/> token property.
    /// </summary>
    internal Func<TState, Guid?>? GetTokenId { get; set; }

    /// <summary>
    /// Gets or sets the compiled setter updating the saga's <see cref="Nullable{Guid}"/> token property.
    /// </summary>
    internal Action<TState, Guid?>? SetTokenId { get; set; }

    /// <inheritdoc />
    public override string ToString() => Name;
}
