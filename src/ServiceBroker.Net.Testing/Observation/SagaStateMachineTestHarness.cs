using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Persistence;
using ServiceBroker.Net.Sagas.Runtime;

namespace ServiceBroker.Net.Testing.Observation;

internal sealed class SagaStateMachineTestHarness<TStateMachine, TState>
    : ISagaStateMachineTestHarness<TStateMachine, TState>
    where TStateMachine : ServiceBrokerStateMachine<TState>
    where TState : class, ISagaState
{
    private static readonly TimeSpan ActiveDeliveryPollInterval = TimeSpan.FromMilliseconds(10);

    private readonly SagaProbeList<TState> _created;
    private readonly SagaProbeList<TState> _sagas;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly TestHarnessOptions _options;
    private readonly Func<bool> _hasActiveDeliveries;

    public SagaStateMachineTestHarness(
        TStateMachine stateMachine,
        SagaProbeList<TState> created,
        SagaProbeList<TState> sagas,
        IServiceScopeFactory scopeFactory,
        ConsumedMessageList consumed,
        FaultedMessageList faulted,
        TestHarnessOptions options,
        Func<bool> hasActiveDeliveries)
    {
        ArgumentNullException.ThrowIfNull(stateMachine);
        ArgumentNullException.ThrowIfNull(created);
        ArgumentNullException.ThrowIfNull(sagas);
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(consumed);
        ArgumentNullException.ThrowIfNull(faulted);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(hasActiveDeliveries);

        StateMachine = stateMachine;
        _created = created;
        _sagas = sagas;
        _scopeFactory = scopeFactory;
        _options = options;
        _hasActiveDeliveries = hasActiveDeliveries;

        HashSet<Type> sagaConsumerTypes = BuildSagaConsumerTypeSet(stateMachine);

        Consumed = new FilteredConsumedMessageList(
            consumed,
            record => MatchesAnyConsumer(record.ConsumerTypes, sagaConsumerTypes));

        Faulted = new FilteredFaultedMessageList(
            faulted,
            record => MatchesAnyConsumer(record.ConsumerTypes, sagaConsumerTypes));
    }

    public TStateMachine StateMachine { get; }

    public ISagaProbeList<TState> Created => _created;

    public ISagaProbeList<TState> Sagas => _sagas;

    public IConsumedMessageList Consumed { get; }

    public IFaultedMessageList Faulted { get; }

    public Task<Guid?> ExistsAsync(Guid correlationId, CancellationToken cancellationToken = default) =>
        WaitForSagaMatchAsync(correlationId, expectedStateName: null, cancellationToken);

    public Task<Guid?> ExistsAsync(Guid correlationId, SagaState state, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(state);
        return WaitForSagaMatchAsync(correlationId, state.Name, cancellationToken);
    }

    public async Task<bool> NotExistsAsync(Guid correlationId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        long startTimestamp = TimeProvider.System.GetTimestamp();
        TimeSpan testTimeout = _options.TestTimeout;
        bool checkedRepository = false;

        while (true)
        {
            int versionBefore = _sagas.GetVersion();
            bool shouldWaitForActiveDeliveries = false;
            if (!_sagas.Contains(correlationId))
            {
                if (checkedRepository || _created.Contains(correlationId))
                {
                    return true;
                }

                // Defer the one-shot backing repository lookup while harness deliveries are in flight
                // so single-connection providers (e.g., SQLite in-memory) do not hit a pending transaction.
                if (_hasActiveDeliveries())
                {
                    shouldWaitForActiveDeliveries = true;
                }
                else
                {
                    checkedRepository = true;
                    TState? persisted = await FindInRepositoryAsync(correlationId, cancellationToken).ConfigureAwait(false);
                    if (persisted is null)
                    {
                        return true;
                    }
                }
            }

            TimeSpan remaining = testTimeout - TimeProvider.System.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                return false;
            }

            TimeSpan waitSlice = shouldWaitForActiveDeliveries
                ? MinPositive(remaining, ActiveDeliveryPollInterval)
                : remaining;

            bool signaled = await _sagas.WaitForChangeAsync(versionBefore, waitSlice, cancellationToken).ConfigureAwait(false);
            if (!signaled && waitSlice >= remaining)
            {
                return false;
            }
        }
    }

    public bool Contains(Guid correlationId) => _sagas.Contains(correlationId);

    public bool ContainsInState(Guid correlationId, SagaState state)
    {
        ArgumentNullException.ThrowIfNull(state);
        return _sagas.TryGet(correlationId, out TState? instance)
            && instance is not null
            && string.Equals(instance.CurrentState, state.Name, StringComparison.Ordinal);
    }

    public async Task<bool> ContainsInStateAsync(Guid correlationId, SagaState state, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(state);
        return (await WaitForSagaMatchAsync(correlationId, state.Name, cancellationToken).ConfigureAwait(false)).HasValue;
    }

    private async Task<Guid?> WaitForSagaMatchAsync(
        Guid correlationId,
        string? expectedStateName,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        long startTimestamp = TimeProvider.System.GetTimestamp();
        TimeSpan testTimeout = _options.TestTimeout;
        bool checkedRepository = false;

        while (true)
        {
            int versionBefore = _sagas.GetVersion();
            if (_sagas.TryGet(correlationId, out TState? observed)
                && observed is not null
                && MatchesState(observed, expectedStateName))
            {
                return correlationId;
            }

            // Query the backing repository once up-front only for untracked sagas when no harness
            // deliveries are in flight, preventing competing scopes from racing an active local
            // transaction (e.g., SQLite in-memory shared connection).
            bool isTrackedByHarness = _sagas.Contains(correlationId) || _created.Contains(correlationId);
            bool shouldWaitForActiveDeliveries = false;
            if (!checkedRepository && !isTrackedByHarness)
            {
                if (_hasActiveDeliveries())
                {
                    shouldWaitForActiveDeliveries = true;
                }
                else
                {
                    checkedRepository = true;
                    TState? persisted = await FindInRepositoryAsync(correlationId, cancellationToken).ConfigureAwait(false);
                    if (persisted is not null && MatchesState(persisted, expectedStateName))
                    {
                        return correlationId;
                    }
                }
            }

            TimeSpan remaining = testTimeout - TimeProvider.System.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                return null;
            }

            TimeSpan waitSlice = shouldWaitForActiveDeliveries
                ? MinPositive(remaining, ActiveDeliveryPollInterval)
                : remaining;

            bool signaled = await _sagas.WaitForChangeAsync(versionBefore, waitSlice, cancellationToken).ConfigureAwait(false);
            if (!signaled && waitSlice >= remaining)
            {
                return null;
            }
        }
    }

    private async Task<TState?> FindInRepositoryAsync(Guid correlationId, CancellationToken cancellationToken)
    {
        await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
        ISagaQueryRepository<TState>? queryRepository = scope.ServiceProvider.GetService<ISagaQueryRepository<TState>>();
        if (queryRepository is null)
        {
            return null;
        }

        return await queryRepository.FindByIdAsync(correlationId, cancellationToken).ConfigureAwait(false);
    }

    private static TimeSpan MinPositive(TimeSpan a, TimeSpan b) => a <= b ? a : b;

    private static bool MatchesState(TState instance, string? expectedStateName) =>
        expectedStateName is null
        || string.Equals(instance.CurrentState, expectedStateName, StringComparison.Ordinal);

    private static HashSet<Type> BuildSagaConsumerTypeSet(TStateMachine stateMachine)
    {
        var consumerTypes = new HashSet<Type>();
        foreach (Type messageType in stateMachine.CompiledGraph.EventsByMessageType.Keys)
        {
            consumerTypes.Add(typeof(SagaEventConsumer<,,>).MakeGenericType(
                typeof(TStateMachine),
                typeof(TState),
                messageType));
        }

        return consumerTypes;
    }

    private static bool MatchesAnyConsumer(IReadOnlyList<Type> recordedTypes, HashSet<Type> sagaConsumerTypes)
    {
        for (int i = 0; i < recordedTypes.Count; i++)
        {
            if (sagaConsumerTypes.Contains(recordedTypes[i]))
            {
                return true;
            }
        }

        return false;
    }
}
