using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// SQL Server implementation of <see cref="IBrokerTransactionContext"/> wrapping a <see cref="SqlConnection"/>
/// and <see cref="SqlTransaction"/> with configurable ownership.
/// </summary>
internal sealed class SqlBrokerTransactionContext : IBrokerTransactionContext, ITransactionLifecycleHooks
{
    private readonly SqlConnection _connection;
    private readonly SqlTransaction _transaction;
    private readonly bool _ownsConnection;
    private readonly bool _ownsTransaction;
    private readonly Lock _hooksGate = new();
    private readonly List<(Action OnCommitted, Action? OnSavepointRollback)> _lifecycleHooks = [];
    private readonly List<(string SavepointName, int HookCount)> _savepointMarkers = [];
    private int _disposed;

    internal SqlBrokerTransactionContext(
        SqlConnection connection,
        SqlTransaction transaction,
        bool ownsConnection = false,
        bool ownsTransaction = true)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        _connection = connection;
        _transaction = transaction;
        _ownsConnection = ownsConnection;
        _ownsTransaction = ownsTransaction;
    }

    internal SqlConnection Connection => _connection;

    internal SqlTransaction Transaction => _transaction;

    internal static SqlBrokerTransactionContext Wrap(SqlConnection connection, SqlTransaction transaction) =>
        new(connection, transaction, ownsConnection: false, ownsTransaction: false);

    internal static SqlBrokerTransactionContext Unwrap(IBrokerTransactionContext transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return transaction as SqlBrokerTransactionContext
            ?? throw new ArgumentException(
                $"Expected a {nameof(SqlBrokerTransactionContext)} instance, but received {transaction.GetType().Name}.",
                nameof(transaction));
    }

    public void RegisterSavepointScopedHook(Action onCommitted, Action? onSavepointRollback = null)
    {
        ArgumentNullException.ThrowIfNull(onCommitted);
        lock (_hooksGate)
        {
            _lifecycleHooks.Add((onCommitted, onSavepointRollback));
        }
    }

    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        await _transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        (Action OnCommitted, Action? OnSavepointRollback)[] committedHooks;
        lock (_hooksGate)
        {
            committedHooks = _lifecycleHooks.Count == 0 ? [] : [.. _lifecycleHooks];
            _lifecycleHooks.Clear();
            _savepointMarkers.Clear();
        }

        foreach ((Action onCommitted, _) in committedHooks)
        {
            onCommitted();
        }
    }

    public async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        ClearLifecycleHooks();
        await _transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task SafeRollbackAsync()
    {
        ClearLifecycleHooks();
        try
        {
            await _transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // Already rolled back, committed, or connection closed.
        }
    }

    public async Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default)
    {
        await SavepointTransactionManager.SaveAsync(_connection, _transaction, savepointName, cancellationToken).ConfigureAwait(false);
        lock (_hooksGate)
        {
            _savepointMarkers.Add((savepointName, _lifecycleHooks.Count));
        }
    }

    public async Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
    {
        bool rolledBack = await SavepointTransactionManager
            .TryRollbackToSavepointAsync(_connection, _transaction, savepointName, cancellationToken)
            .ConfigureAwait(false);
        if (!rolledBack)
        {
            return false;
        }

        List<Action> rollbackCallbacks = [];
        lock (_hooksGate)
        {
            int markerIndex = -1;
            for (int i = _savepointMarkers.Count - 1; i >= 0; i--)
            {
                if (string.Equals(_savepointMarkers[i].SavepointName, savepointName, StringComparison.OrdinalIgnoreCase))
                {
                    markerIndex = i;
                    break;
                }
            }

            if (markerIndex >= 0)
            {
                int targetHookCount = _savepointMarkers[markerIndex].HookCount;
                if (markerIndex + 1 < _savepointMarkers.Count)
                {
                    _savepointMarkers.RemoveRange(markerIndex + 1, _savepointMarkers.Count - markerIndex - 1);
                }

                for (int i = _lifecycleHooks.Count - 1; i >= targetHookCount; i--)
                {
                    if (_lifecycleHooks[i].OnSavepointRollback is { } rollbackCallback)
                    {
                        rollbackCallbacks.Add(rollbackCallback);
                    }
                }

                if (_lifecycleHooks.Count > targetHookCount)
                {
                    _lifecycleHooks.RemoveRange(targetHookCount, _lifecycleHooks.Count - targetHookCount);
                }
            }
        }

        foreach (Action callback in rollbackCallbacks)
        {
            callback();
        }

        return true;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        ClearLifecycleHooks();

        if (_ownsTransaction)
        {
            await _transaction.DisposeAsync().ConfigureAwait(false);
        }

        if (_ownsConnection)
        {
            await _connection.DisposeAsync().ConfigureAwait(false);
        }
    }

    private void ClearLifecycleHooks()
    {
        lock (_hooksGate)
        {
            _lifecycleHooks.Clear();
            _savepointMarkers.Clear();
        }
    }
}
