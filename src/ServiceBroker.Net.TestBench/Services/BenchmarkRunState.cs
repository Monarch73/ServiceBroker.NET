using System.Diagnostics;
using ServiceBroker.Net.TestBench.Models;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Thread-safe per-run accumulator tracking warmup and measured completion plus pre-allocated E2E latency samples.
/// </summary>
internal sealed class BenchmarkRunState
{
    private readonly int _messageCount;
    private readonly int _warmupCount;
    private readonly double[] _latencies;
    private readonly TaskCompletionSource _warmupDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _measuredDone = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private int _warmupReceived;
    private int _measuredReceived;
    private int _measuredWritten;

    /// <summary>Initializes a new benchmark state tracker for a single run.</summary>
    public BenchmarkRunState(int messageCount, int warmupCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(messageCount);
        ArgumentOutOfRangeException.ThrowIfNegative(warmupCount);

        _messageCount = messageCount;
        _warmupCount = warmupCount;
        _latencies = new double[messageCount];

        if (warmupCount == 0)
        {
            _warmupDone.TrySetResult();
        }
    }

    /// <summary>Records a consumed warmup or measured benchmark message.</summary>
    public void RecordMessage(BenchmarkMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (message.Sequence < 0)
        {
            if (Interlocked.Increment(ref _warmupReceived) >= _warmupCount)
            {
                _warmupDone.TrySetResult();
            }

            return;
        }

        double latencyMs = Stopwatch.GetElapsedTime(message.SentTimestampTicks).TotalMilliseconds;
        int slot = Interlocked.Increment(ref _measuredReceived) - 1;
        if ((uint)slot < (uint)_latencies.Length)
        {
            _latencies[slot] = latencyMs;
            if (Interlocked.Increment(ref _measuredWritten) >= _messageCount)
            {
                _measuredDone.TrySetResult();
            }
        }
    }

    /// <summary>Waits until all warmup messages have been consumed or <paramref name="cancellationToken"/> fires.</summary>
    public Task WaitForWarmupAsync(CancellationToken cancellationToken) =>
        _warmupDone.Task.WaitAsync(cancellationToken);

    /// <summary>Waits until all measured messages have been consumed and recorded or <paramref name="cancellationToken"/> fires.</summary>
    public Task WaitForMeasuredAsync(CancellationToken cancellationToken) =>
        _measuredDone.Task.WaitAsync(cancellationToken);

    /// <summary>Returns the recorded latency samples written so far.</summary>
    public ReadOnlySpan<double> GetRecordedLatencies()
    {
        int written = Math.Min(Volatile.Read(ref _measuredWritten), _latencies.Length);
        return _latencies.AsSpan(0, written);
    }
}
