using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Owns shared cross-worker concurrency slots, diagnostic counters, queue disabled state,
/// poison thresholds, and connected stream snapshots for the receive pipeline.
/// </summary>
internal sealed class ReceivePipelineState : IReceiveEndpointDiagnostics, IDisposable
{
    private readonly SemaphoreSlim _globalWorkerSlots;
    private readonly int _defaultPoisonRollbackThreshold;
    private readonly ConcurrentDictionary<string, long> _receiveBatchCounts = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, int> _poisonThresholds = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _disabledQueues = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, EndpointDeadlockRecoveryGate> _deadlockRecoveryGates = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, ConnectedClientStreamDto> _connectedStreams = new(StringComparer.Ordinal);
    private long _leaseExtensionCount;
    private long _leaseExpirationCount;
    private long _quarantinedPoisonCount;
    private long _queueDisabledDetectionCount;
    private long _activeStreamCount;
    private long _activeSqlWorkerCount;
    private long _totalSqlReceiveRoundTrips;
    private int _disposed;

    public ReceivePipelineState(IOptions<SqlServerTransportOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);

        SqlServerTransportOptions opts = options.Value;
        _defaultPoisonRollbackThreshold = opts.DefaultPoisonRollbackThreshold;
        int maxWorkers = Math.Max(1, opts.MaxTotalSqlReceiveWorkers);
        _globalWorkerSlots = new SemaphoreSlim(maxWorkers, maxWorkers);
    }

    public long ActiveStreamCount => Volatile.Read(ref _activeStreamCount);

    public long ActiveSqlWorkerCount => Volatile.Read(ref _activeSqlWorkerCount);

    public long LeaseExtensionCount => Volatile.Read(ref _leaseExtensionCount);

    public long LeaseExpirationCount => Volatile.Read(ref _leaseExpirationCount);

    public long QuarantinedPoisonCount => Volatile.Read(ref _quarantinedPoisonCount);

    public long QueueDisabledDetectionCount => Volatile.Read(ref _queueDisabledDetectionCount);

    public long TotalSqlReceiveRoundTrips => Volatile.Read(ref _totalSqlReceiveRoundTrips);

    public long GetReceiveBatchCount(string endpointName) =>
        _receiveBatchCounts.TryGetValue(endpointName, out long count) ? count : 0;

    public bool IsQueueDisabled(string endpointName) => _disabledQueues.ContainsKey(endpointName);

    public EndpointDeadlockRecoveryGate GetDeadlockRecoveryGate(string endpointName) =>
        _deadlockRecoveryGates.GetOrAdd(endpointName, static _ => new EndpointDeadlockRecoveryGate());

    public IReadOnlyList<string> GetDisabledEndpoints() => [.. _disabledQueues.Keys];

    public IReadOnlyList<ConnectedClientStreamDto> GetConnectedClients() =>
        _connectedStreams.Values
            .OrderBy(static c => c.EndpointName, StringComparer.OrdinalIgnoreCase)
            .ThenBy(static c => c.ConnectedAtUtc)
            .ToArray();

    public Task WaitForGlobalWorkerSlotAsync(CancellationToken cancellationToken) =>
        _globalWorkerSlots.WaitAsync(cancellationToken);

    public void ReleaseGlobalWorkerSlot() =>
        _globalWorkerSlots.Release();

    public void SetPoisonRollbackThreshold(string endpointName, int threshold)
    {
        if (!string.IsNullOrWhiteSpace(endpointName) && threshold > 0)
        {
            _poisonThresholds[endpointName] = Math.Clamp(
                threshold,
                PoisonMessageGuard.MinRollbackThreshold,
                PoisonMessageGuard.MaxRollbackThreshold);
        }
    }

    public int GetPoisonRollbackThreshold(string endpointName) =>
        _poisonThresholds.TryGetValue(endpointName, out int configuredThreshold)
            ? configuredThreshold
            : _defaultPoisonRollbackThreshold;

    public void RegisterConnectedStream(ConnectedClientStreamDto stream)
    {
        ArgumentNullException.ThrowIfNull(stream);

        if (_connectedStreams.TryAdd(stream.StreamId, stream))
        {
            Interlocked.Increment(ref _activeStreamCount);
        }
        else
        {
            _connectedStreams[stream.StreamId] = stream;
        }
    }

    public void UnregisterConnectedStream(string streamId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(streamId);

        if (_connectedStreams.TryRemove(streamId, out _))
        {
            Interlocked.Decrement(ref _activeStreamCount);
        }
    }

    public void IncrementActiveSqlWorker(string endpointName, bool isTemporary = false)
    {
        Interlocked.Increment(ref _activeSqlWorkerCount);
        ServiceBrokerMetrics.AdjustActiveSqlWorkers(
            ServiceBrokerDiagnostics.GetMetricDestinationName(endpointName, isTemporary),
            +1);
    }

    public void DecrementActiveSqlWorker(string endpointName, bool isTemporary = false)
    {
        Interlocked.Decrement(ref _activeSqlWorkerCount);
        ServiceBrokerMetrics.AdjustActiveSqlWorkers(
            ServiceBrokerDiagnostics.GetMetricDestinationName(endpointName, isTemporary),
            -1);
    }

    public void IncrementSqlReceiveRoundTrip() =>
        Interlocked.Increment(ref _totalSqlReceiveRoundTrips);

    public void IncrementReceiveBatchCount(string endpointName) =>
        _receiveBatchCounts.AddOrUpdate(endpointName, 1, static (_, prev) => prev + 1);

    public void MarkQueueDisabled(string endpointName, DateTimeOffset detectedAtUtc)
    {
        _disabledQueues[endpointName] = detectedAtUtc;
        Interlocked.Increment(ref _queueDisabledDetectionCount);
    }

    public void ClearQueueDisabledState(string endpointName) =>
        _disabledQueues.TryRemove(endpointName, out _);

    public void IncrementLeaseExtension() =>
        Interlocked.Increment(ref _leaseExtensionCount);

    public void IncrementLeaseExpiration() =>
        Interlocked.Increment(ref _leaseExpirationCount);

    public void IncrementQuarantinedPoison() =>
        Interlocked.Increment(ref _quarantinedPoisonCount);

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _globalWorkerSlots.Dispose();
            foreach (EndpointDeadlockRecoveryGate gate in _deadlockRecoveryGates.Values)
            {
                gate.Dispose();
            }

            _deadlockRecoveryGates.Clear();
        }
    }
}
