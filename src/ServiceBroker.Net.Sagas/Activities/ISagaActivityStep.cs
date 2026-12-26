namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Internal compiled activity step executed in declared order during saga event or lifecycle processing.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
internal interface ISagaActivityStep<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Executes this activity step.
    /// </summary>
    Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken);
}
