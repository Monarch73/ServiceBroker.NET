namespace ServiceBroker.Net.Sagas.Configuration;

/// <summary>
/// Fluent configurator defining delivery options and receipt correlation for a <see cref="SagaSchedule{TState, TMessage}"/>.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The scheduled message contract type.</typeparam>
public interface ISagaScheduleConfigurator<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Gets or sets the static default delay applied when scheduling without a per-call override.
    /// </summary>
    TimeSpan? Delay { get; set; }

    /// <summary>
    /// Gets or sets an optional dynamic delay selector evaluated against the saga context when scheduling.
    /// </summary>
    Func<BehaviorContext<TState>, TimeSpan>? DelayProvider { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether scheduled messages are published instead of sent point-to-point
    /// to the saga's own endpoint. Defaults to <see langword="false"/>.
    /// </summary>
    bool UsePublish { get; set; }

    /// <summary>
    /// Gets or sets an optional explicit destination endpoint overriding the saga's own endpoint when
    /// <see cref="UsePublish"/> is <see langword="false"/>.
    /// </summary>
    string? DestinationEndpoint { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether scheduled messages set <c>PartitionKey</c> to the saga's
    /// <see cref="ISagaState.CorrelationId"/>. Defaults to <see langword="true"/>.
    /// </summary>
    bool UsePartitionKey { get; set; }

    /// <summary>
    /// Configures correlation and missing-instance behavior for the schedule's receipt event.
    /// </summary>
    /// <param name="configure">Callback configuring the receipt event correlation.</param>
    void Received(Action<IEventCorrelationConfigurator<TState, TMessage>> configure);
}
