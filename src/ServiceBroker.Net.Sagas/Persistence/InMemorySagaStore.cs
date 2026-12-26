using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Text.Json;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Thread-safe singleton storage backing <see cref="InMemorySagaRepository{TState}"/> with
/// reference-counted per-<c>CorrelationId</c> locking and JSON snapshot rollback.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public sealed class InMemorySagaStore<TState> : IDisposable
    where TState : class, ISagaState
{
    private static readonly JsonSerializerOptions SnapshotSerializerOptions = new()
    {
        IncludeFields = false,
        PropertyNameCaseInsensitive = true,
    };

    private readonly InMemorySagaRepositoryOptions _options;
    private readonly ConcurrentDictionary<Guid, TState> _entries = new();
    private readonly Lock _locksGuard = new();
    private readonly Dictionary<Guid, RefCountedLock> _locks = [];
    private readonly SemaphoreSlim _predicateLookupLock = new(1, 1);
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemorySagaStore{TState}"/> class.
    /// </summary>
    /// <param name="options">Optional store options; defaults to <see cref="InMemorySagaRepositoryOptions.CloneOnRead"/> = <see langword="true"/>.</param>
    public InMemorySagaStore(InMemorySagaRepositoryOptions? options = null)
    {
        _options = options ?? new InMemorySagaRepositoryOptions();
    }

    /// <summary>
    /// Gets the total number of currently stored saga instances.
    /// </summary>
    public int Count => _entries.Count;

    /// <summary>
    /// Executes a saga correlation and behavior callback inside the appropriate concurrency lock,
    /// rolling back uncommitted state mutations if an exception is thrown.
    /// </summary>
    internal async Task<SagaExecutionResult> ExecuteAsync<TMessage>(
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        IServiceProvider scopedServices,
        Func<SagaInstanceContext<TState, TMessage>, CancellationToken, Task<SagaExecutionResult>> behavior,
        Action? onFailure,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(scopedServices);
        ArgumentNullException.ThrowIfNull(behavior);

        if (plan.UsesCorrelationId)
        {
            Guid correlationId = plan.ResolveCorrelationId(context);
            return await ExecuteForIdAsync(
                correlationId,
                plan,
                context,
                scopedServices,
                behavior,
                onFailure,
                cancellationToken).ConfigureAwait(false);
        }

        // Expression-based correlation: serialize lookup/insert to prevent duplicate instances
        // for the same external correlation key while keeping ById calls fully parallel.
        await _predicateLookupLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (plan.PredicateFactory is null || plan.InMemoryPredicate is null)
            {
                return SagaExecutionResult.NotFound();
            }

            // Evaluate SQL predicate factory first so null-selector checks match EF Core behavior identically.
            if (plan.PredicateFactory(context) is null)
            {
                return SagaExecutionResult.NotFound();
            }

            Guid? matchedId = FindMatchingId(plan.InMemoryPredicate, context);
            if (matchedId is { } existingId)
            {
                return await ExecuteForIdAsync(
                    existingId,
                    plan,
                    context,
                    scopedServices,
                    behavior,
                    onFailure,
                    cancellationToken).ConfigureAwait(false);
            }

            if (!plan.CanCreateInstance)
            {
                return SagaExecutionResult.NotFound();
            }

            Guid newId = plan.ResolveNewInstanceId(context);
            return await ExecuteForIdAsync(
                newId,
                plan,
                context,
                scopedServices,
                behavior,
                onFailure,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _predicateLookupLock.Release();
        }
    }

    /// <summary>
    /// Finds a saga instance by its <paramref name="correlationId"/>.
    /// </summary>
    public async Task<TState?> FindByIdAsync(Guid correlationId, CancellationToken cancellationToken = default)
    {
        if (correlationId == Guid.Empty)
        {
            return null;
        }

        RefCountedLock gate = AcquireLockHandle(correlationId);
        bool acquired = false;
        try
        {
            await gate.Semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
            acquired = true;

            if (!_entries.TryGetValue(correlationId, out TState? stored))
            {
                return null;
            }

            return _options.CloneOnRead ? Clone(stored) : stored;
        }
        finally
        {
            ReleaseLockHandle(correlationId, gate, acquired);
        }
    }

    /// <summary>
    /// Returns all persisted saga instances matching the optional <paramref name="predicate"/>.
    /// </summary>
    public Task<IReadOnlyList<TState>> QueryAsync(
        Expression<Func<TState, bool>>? predicate = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Func<TState, bool>? compiled = predicate?.Compile();

        var results = new List<TState>();
        foreach (TState stored in _entries.Values)
        {
            cancellationToken.ThrowIfCancellationRequested();
            TState candidate = _options.CloneOnRead ? Clone(stored) : stored;
            if (compiled is null || compiled(candidate))
            {
                results.Add(candidate);
            }
        }

        return Task.FromResult<IReadOnlyList<TState>>(results);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _predicateLookupLock.Dispose();

        lock (_locksGuard)
        {
            foreach (RefCountedLock entry in _locks.Values)
            {
                entry.Semaphore.Dispose();
            }

            _locks.Clear();
        }
    }

    private async Task<SagaExecutionResult> ExecuteForIdAsync<TMessage>(
        Guid correlationId,
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        IServiceProvider scopedServices,
        Func<SagaInstanceContext<TState, TMessage>, CancellationToken, Task<SagaExecutionResult>> behavior,
        Action? onFailure,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        RefCountedLock gate = AcquireLockHandle(correlationId);
        bool acquired = false;
        try
        {
            await gate.Semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
            acquired = true;

            bool exists = _entries.TryGetValue(correlationId, out TState? stored);
            if (!exists && !plan.CanCreateInstance)
            {
                return SagaExecutionResult.NotFound();
            }

            byte[]? preAttemptSnapshot = null;
            TState workingInstance;
            bool isNew;

            if (exists && stored is not null)
            {
                isNew = false;
                preAttemptSnapshot = SerializeSnapshot(stored);
                workingInstance = _options.CloneOnRead ? DeserializeSnapshot(preAttemptSnapshot) : stored;
            }
            else
            {
                isNew = true;
                workingInstance = plan.CreateInstance(context, correlationId);
            }

            SagaExecutionResult result;
            try
            {
                result = await behavior(
                    new SagaInstanceContext<TState, TMessage>
                    {
                        Instance = workingInstance,
                        IsNew = isNew,
                        ConsumeContext = context,
                        ScopedServices = scopedServices,
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                if (!isNew && !_options.CloneOnRead && preAttemptSnapshot is not null)
                {
                    _entries[correlationId] = DeserializeSnapshot(preAttemptSnapshot);
                }

                onFailure?.Invoke();
                throw;
            }

            if (result.ShouldDelete)
            {
                if (!isNew)
                {
                    _entries.TryRemove(correlationId, out _);
                }
            }
            else if (result.ShouldPersist)
            {
                workingInstance.Version = isNew
                    ? Math.Max(workingInstance.Version, 0) + 1
                    : workingInstance.Version + 1;
                _entries[correlationId] = workingInstance;
            }

            return result;
        }
        finally
        {
            ReleaseLockHandle(correlationId, gate, acquired);
        }
    }

    private Guid? FindMatchingId<TMessage>(
        Func<TState, ConsumeContext<TMessage>, bool> predicate,
        ConsumeContext<TMessage> context)
        where TMessage : class
    {
        foreach ((Guid id, TState state) in _entries)
        {
            if (predicate(state, context))
            {
                return id;
            }
        }

        return null;
    }

    private RefCountedLock AcquireLockHandle(Guid correlationId)
    {
        lock (_locksGuard)
        {
            if (!_locks.TryGetValue(correlationId, out RefCountedLock? entry))
            {
                entry = new RefCountedLock();
                _locks[correlationId] = entry;
            }

            entry.RefCount++;
            return entry;
        }
    }

    private void ReleaseLockHandle(Guid correlationId, RefCountedLock entry, bool acquired)
    {
        if (acquired)
        {
            entry.Semaphore.Release();
        }

        lock (_locksGuard)
        {
            entry.RefCount--;
            if (entry.RefCount == 0
                && _locks.TryGetValue(correlationId, out RefCountedLock? current)
                && ReferenceEquals(current, entry))
            {
                _locks.Remove(correlationId);
                entry.Semaphore.Dispose();
            }
        }
    }

    private static TState Clone(TState source) => DeserializeSnapshot(SerializeSnapshot(source));

    private static byte[] SerializeSnapshot(TState source) =>
        JsonSerializer.SerializeToUtf8Bytes(source, SnapshotSerializerOptions);

    private static TState DeserializeSnapshot(byte[] snapshot) =>
        JsonSerializer.Deserialize<TState>(snapshot, SnapshotSerializerOptions)
        ?? throw new InvalidOperationException($"Failed to deserialize saga snapshot for '{typeof(TState).FullName}'.");

    private sealed class RefCountedLock
    {
        public SemaphoreSlim Semaphore { get; } = new(1, 1);

        public int RefCount;
    }
}
