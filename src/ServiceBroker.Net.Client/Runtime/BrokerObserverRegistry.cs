using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Thread-safe registry for dynamically connected lifecycle observers (<c>IBus.Connect*Observer</c>).
/// Intentionally has zero DI observer constructor dependencies so it can be injected directly into
/// <see cref="ClientBus"/> without introducing circular dependency graphs when observers inject <see cref="IBus"/>.
/// </summary>
internal sealed class BrokerObserverRegistry
{
    private readonly ObserverList<IBusObserver> _busObservers = new();
    private readonly ObserverList<IReceiveObserver> _receiveObservers = new();
    private readonly ObserverList<IConsumeObserver> _consumeObservers = new();
    private readonly ObserverList<ISendObserver> _sendObservers = new();
    private readonly ObserverList<IPublishObserver> _publishObservers = new();

    public IDisposable ConnectBusObserver(IBusObserver observer) => _busObservers.Connect(observer);

    public IDisposable ConnectReceiveObserver(IReceiveObserver observer) => _receiveObservers.Connect(observer);

    public IDisposable ConnectConsumeObserver(IConsumeObserver observer) => _consumeObservers.Connect(observer);

    public IDisposable ConnectSendObserver(ISendObserver observer) => _sendObservers.Connect(observer);

    public IDisposable ConnectPublishObserver(IPublishObserver observer) => _publishObservers.Connect(observer);

    public (IBusObserver[] Observers, long Version) GetDynamicBusObservers() => _busObservers.GetSnapshot();

    public (IReceiveObserver[] Observers, long Version) GetDynamicReceiveObservers() => _receiveObservers.GetSnapshot();

    public (IConsumeObserver[] Observers, long Version) GetDynamicConsumeObservers() => _consumeObservers.GetSnapshot();

    public (ISendObserver[] Observers, long Version) GetDynamicSendObservers() => _sendObservers.GetSnapshot();

    public (IPublishObserver[] Observers, long Version) GetDynamicPublishObservers() => _publishObservers.GetSnapshot();

    private sealed class ObserverList<TObserver>
        where TObserver : class
    {
        private static readonly Snapshot EmptySnapshot = new([], 0);

        private readonly Lock _gate = new();
        private readonly List<(long Id, TObserver Observer)> _entries = [];
        private Snapshot _snapshot = EmptySnapshot;
        private long _nextId;

        public (TObserver[] Observers, long Version) GetSnapshot()
        {
            Snapshot snapshot = Volatile.Read(ref _snapshot);
            return (snapshot.Observers, snapshot.Version);
        }

        public IDisposable Connect(TObserver observer)
        {
            ArgumentNullException.ThrowIfNull(observer);

            long id;
            lock (_gate)
            {
                id = ++_nextId;
                _entries.Add((id, observer));
                PublishSnapshotLocked();
            }

            return new Subscription(this, id);
        }

        private void Disconnect(long id)
        {
            lock (_gate)
            {
                for (int i = 0; i < _entries.Count; i++)
                {
                    if (_entries[i].Id == id)
                    {
                        _entries.RemoveAt(i);
                        PublishSnapshotLocked();
                        return;
                    }
                }
            }
        }

        private void PublishSnapshotLocked()
        {
            TObserver[] next = _entries.Count == 0 ? [] : new TObserver[_entries.Count];
            for (int i = 0; i < _entries.Count; i++)
            {
                next[i] = _entries[i].Observer;
            }

            Volatile.Write(ref _snapshot, new Snapshot(next, _snapshot.Version + 1));
        }

        private sealed record Snapshot(TObserver[] Observers, long Version);

        private sealed class Subscription(ObserverList<TObserver> owner, long id) : IDisposable
        {
            private ObserverList<TObserver>? _owner = owner;

            public void Dispose()
            {
                ObserverList<TObserver>? current = Interlocked.Exchange(ref _owner, null);
                current?.Disconnect(id);
            }
        }
    }
}
