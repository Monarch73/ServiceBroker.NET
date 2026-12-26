using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Provides live event-driven observation probes and repository-backed assertions scoped to a single
/// state machine <typeparamref name="TStateMachine"/> and state type <typeparamref name="TState"/>.
/// </summary>
/// <typeparam name="TStateMachine">The concrete saga state machine type.</typeparam>
/// <typeparam name="TState">The saga state CLR type.</typeparam>
public interface ISagaStateMachineTestHarness<TStateMachine, TState>
    where TStateMachine : ServiceBrokerStateMachine<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Gets the registered state machine instance being observed.
    /// </summary>
    TStateMachine StateMachine { get; }

    /// <summary>
    /// Gets the probe list of saga instances created during the test run (retained even if later finalized and deleted).
    /// </summary>
    ISagaProbeList<TState> Created { get; }

    /// <summary>
    /// Gets the probe list of currently active (non-deleted) saga instances observed during the test run.
    /// </summary>
    ISagaProbeList<TState> Sagas { get; }

    /// <summary>
    /// Gets the live filtered list of messages consumed by this state machine's consumer adapters.
    /// </summary>
    IConsumedMessageList Consumed { get; }

    /// <summary>
    /// Gets the live filtered list of faulted attempts executed by this state machine's consumer adapters.
    /// </summary>
    IFaultedMessageList Faulted { get; }

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for a saga with the given <paramref name="correlationId"/> to exist.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns>The matching <paramref name="correlationId"/> if found before timeout; otherwise <see langword="null"/>.</returns>
    Task<Guid?> ExistsAsync(Guid correlationId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for a saga with the given <paramref name="correlationId"/>
    /// to exist in the specified <paramref name="state"/>.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="state">The expected state.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns>The matching <paramref name="correlationId"/> if found in <paramref name="state"/> before timeout; otherwise <see langword="null"/>.</returns>
    Task<Guid?> ExistsAsync(Guid correlationId, SagaState state, CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks whether a saga with the given <paramref name="correlationId"/> does not exist, waiting up to
    /// <see cref="TestHarnessOptions.TestTimeout"/> for deletion if it is currently active.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns><see langword="true"/> if the saga does not exist before timeout; otherwise <see langword="false"/>.</returns>
    Task<bool> NotExistsAsync(Guid correlationId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks synchronously whether an active saga with the given <paramref name="correlationId"/> is currently tracked.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <returns><see langword="true"/> if present; otherwise <see langword="false"/>.</returns>
    bool Contains(Guid correlationId);

    /// <summary>
    /// Checks synchronously whether an active saga with the given <paramref name="correlationId"/> is currently in <paramref name="state"/>.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="state">The expected state.</param>
    /// <returns><see langword="true"/> if present and in <paramref name="state"/>; otherwise <see langword="false"/>.</returns>
    bool ContainsInState(Guid correlationId, SagaState state);

    /// <summary>
    /// Waits up to <see cref="TestHarnessOptions.TestTimeout"/> for a saga with the given <paramref name="correlationId"/>
    /// to be in <paramref name="state"/>.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="state">The expected state.</param>
    /// <param name="cancellationToken">Token used to cancel waiting.</param>
    /// <returns><see langword="true"/> if observed in <paramref name="state"/> before timeout; otherwise <see langword="false"/>.</returns>
    Task<bool> ContainsInStateAsync(Guid correlationId, SagaState state, CancellationToken cancellationToken = default);
}
