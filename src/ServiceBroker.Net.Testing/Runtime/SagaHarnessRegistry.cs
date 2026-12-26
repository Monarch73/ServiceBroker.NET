using System.Collections.Concurrent;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Testing.Observation;

namespace ServiceBroker.Net.Testing.Runtime;

internal sealed class SagaHarnessRegistry
{
    private readonly TestHarnessOptions _options;
    private readonly ConcurrentDictionary<(Type StateType, string MachineName), object> _probes = new();

    public SagaHarnessRegistry(TestHarnessOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    public (SagaProbeList<TState> Created, SagaProbeList<TState> Sagas) GetOrCreateProbes<TState>(string machineName)
        where TState : class, ISagaState
    {
        SagaProbePair<TState> pair = GetOrCreatePair<TState>(machineName);
        return (pair.Created, pair.Sagas);
    }

    public void RecordCreated<TState>(string machineName, TState instance)
        where TState : class, ISagaState
    {
        SagaProbePair<TState> pair = GetOrCreatePair<TState>(machineName);
        pair.Created.AddIfAbsent(instance);
        pair.Sagas.Upsert(instance);
    }

    public void RecordUpdated<TState>(string machineName, TState instance)
        where TState : class, ISagaState
    {
        SagaProbePair<TState> pair = GetOrCreatePair<TState>(machineName);
        pair.Sagas.Upsert(instance);
    }

    public void RecordFinalized<TState>(string machineName, TState instance, bool deleted)
        where TState : class, ISagaState
    {
        SagaProbePair<TState> pair = GetOrCreatePair<TState>(machineName);
        if (deleted)
        {
            pair.Sagas.Remove(instance.CorrelationId);
        }
        else
        {
            pair.Sagas.Upsert(instance);
        }
    }

    private SagaProbePair<TState> GetOrCreatePair<TState>(string machineName)
        where TState : class, ISagaState
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(machineName);

        object boxed = _probes.GetOrAdd(
            (typeof(TState), machineName),
            static (_, options) => new SagaProbePair<TState>(options),
            _options);

        return (SagaProbePair<TState>)boxed;
    }

    private sealed class SagaProbePair<TState>(TestHarnessOptions options)
        where TState : class, ISagaState
    {
        public SagaProbeList<TState> Created { get; } = new(options);

        public SagaProbeList<TState> Sagas { get; } = new(options);
    }
}
