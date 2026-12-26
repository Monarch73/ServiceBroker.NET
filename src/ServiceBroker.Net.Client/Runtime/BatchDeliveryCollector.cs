using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Collects validated deliveries for a single batch message type on a single stream, flushing on
/// <see cref="BatchOptions.MessageLimit"/>, <see cref="TimeProvider"/>-driven <see cref="BatchOptions.TimeLimit"/>,
/// or graceful <see cref="BatchCompletionMode.Shutdown"/> while bounding concurrent batch executions.
/// </summary>
internal sealed class BatchDeliveryCollector : IAsyncDisposable
{
    private readonly Lock _gate = new();
    private readonly List<BufferedBatchItem> _buffer;
    private readonly List<Task> _activeFlushTasks = [];
    private readonly SemaphoreSlim _concurrencySemaphore;
    private readonly ITimer _flushTimer;
    private readonly BatchOptions _options;
    private readonly Func<Type, IReadOnlyList<BufferedBatchItem>, BatchCompletionMode, CancellationToken, Task> _flushCallback;
    private readonly CancellationToken _streamAbortToken;
    private readonly Type _messageType;

    private bool _closed;
    private bool _aborted;
    private int _disposed;

    public BatchDeliveryCollector(
        Type messageType,
        BatchOptions options,
        TimeProvider timeProvider,
        Func<Type, IReadOnlyList<BufferedBatchItem>, BatchCompletionMode, CancellationToken, Task> flushCallback,
        CancellationToken streamAbortToken)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(flushCallback);

        _messageType = messageType;
        _options = options.Clone();
        _buffer = new List<BufferedBatchItem>(Math.Max(1, _options.MessageLimit));
        _concurrencySemaphore = new SemaphoreSlim(_options.ConcurrencyLimit, _options.ConcurrencyLimit);
        _flushCallback = flushCallback;
        _streamAbortToken = streamAbortToken;
        _flushTimer = timeProvider.CreateTimer(
            static state => ((BatchDeliveryCollector)state!).OnTimeLimitElapsed(),
            this,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan);
    }

    public bool TryEnqueue(BufferedBatchItem item)
    {
        ArgumentNullException.ThrowIfNull(item);

        lock (_gate)
        {
            if (_closed || _aborted)
            {
                return false;
            }

            _buffer.Add(item);
            if (_buffer.Count >= _options.MessageLimit)
            {
                DisarmTimerLocked();
                StartFlushTaskLocked(DrainBufferLocked(), BatchCompletionMode.MessageLimit);
            }
            else if (_buffer.Count == 1)
            {
                _flushTimer.Change(_options.TimeLimit, Timeout.InfiniteTimeSpan);
            }
        }

        return true;
    }

    public async Task FlushAsync(
        BatchCompletionMode mode,
        bool closeCollector = false,
        CancellationToken cancellationToken = default)
    {
        Task[] pendingTasks;
        lock (_gate)
        {
            if (closeCollector)
            {
                _closed = true;
            }

            DisarmTimerLocked();
            if (!_aborted && _buffer.Count > 0)
            {
                BufferedBatchItem[] items = DrainBufferLocked();
                StartFlushTaskLocked(items, mode);
            }

            PruneCompletedTasksLocked();
            pendingTasks = _activeFlushTasks.Count == 0 ? [] : [.. _activeFlushTasks];
        }

        if (pendingTasks.Length > 0)
        {
            try
            {
                await Task.WhenAll(pendingTasks).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested || _streamAbortToken.IsCancellationRequested)
            {
                // Bounded drain wait elapsed or stream aborted.
            }
        }
    }

    public async Task AbortAsync()
    {
        BufferedBatchItem[] discarded;
        Task[] pendingTasks;
        lock (_gate)
        {
            _aborted = true;
            _closed = true;
            DisarmTimerLocked();
            discarded = _buffer.Count == 0 ? [] : DrainBufferLocked();
            PruneCompletedTasksLocked();
            pendingTasks = _activeFlushTasks.Count == 0 ? [] : [.. _activeFlushTasks];
        }

        for (int i = 0; i < discarded.Length; i++)
        {
            await discarded[i].StopHeartbeatAsync().ConfigureAwait(false);
            discarded[i].SignalCompleted();
        }

        if (pendingTasks.Length > 0)
        {
            try
            {
                await Task.WhenAll(pendingTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected on abrupt stream abort.
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await AbortAsync().ConfigureAwait(false);
        await _flushTimer.DisposeAsync().ConfigureAwait(false);
        _concurrencySemaphore.Dispose();
    }

    private void OnTimeLimitElapsed()
    {
        lock (_gate)
        {
            if (_aborted || _buffer.Count == 0)
            {
                return;
            }

            DisarmTimerLocked();
            BufferedBatchItem[] items = DrainBufferLocked();
            StartFlushTaskLocked(items, BatchCompletionMode.TimeLimit);
        }
    }

    private void StartFlushTaskLocked(BufferedBatchItem[] items, BatchCompletionMode mode)
    {
        PruneCompletedTasksLocked();
        Task flushTask = ExecuteFlushAsync(items, mode);
        _activeFlushTasks.Add(flushTask);
    }

    private async Task ExecuteFlushAsync(BufferedBatchItem[] items, BatchCompletionMode mode)
    {
        bool acquired = false;
        try
        {
            await _concurrencySemaphore.WaitAsync(_streamAbortToken).ConfigureAwait(false);
            acquired = true;
            await _flushCallback(_messageType, items, mode, _streamAbortToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_streamAbortToken.IsCancellationRequested)
        {
            // Stream dropped before or during batch execution; discard without settling.
        }
        finally
        {
            if (acquired)
            {
                _concurrencySemaphore.Release();
            }

            for (int i = 0; i < items.Length; i++)
            {
                await items[i].StopHeartbeatAsync().ConfigureAwait(false);
                items[i].SignalCompleted();
            }
        }
    }

    private BufferedBatchItem[] DrainBufferLocked()
    {
        BufferedBatchItem[] drained = [.. _buffer];
        _buffer.Clear();
        return drained;
    }

    private void DisarmTimerLocked() =>
        _flushTimer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);

    private void PruneCompletedTasksLocked()
    {
        for (int i = _activeFlushTasks.Count - 1; i >= 0; i--)
        {
            if (_activeFlushTasks[i].IsCompleted)
            {
                _activeFlushTasks.RemoveAt(i);
            }
        }
    }
}
