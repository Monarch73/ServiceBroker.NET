using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

/// <summary>
/// Singleton background service claiming pending <c>OutboxMessage</c> rows in sequence order
/// and dispatching them as contiguous raw batches to <see cref="IRawBrokerTransportDispatcher"/>.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class OutboxDeliveryService<TDbContext> : IServiceBrokerHostedService, IOutboxDeliveryService, IDisposable
    where TDbContext : DbContext
{
    private const double MinJitterFactor = 0.85;
    private const double MaxJitterFactor = 1.15;
    private const int MaxBackoffExponent = 10;
    private static readonly TimeSpan ShutdownLockReleaseTimeout = TimeSpan.FromSeconds(2);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly EfCoreOutboxOptions _options;
    private readonly IRawBrokerTransportDispatcher _dispatcher;
    private readonly OutboxDeliverySignal<TDbContext> _signal;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<OutboxDeliveryService<TDbContext>> _logger;

    private readonly Lock _lifecycleLock = new();
    private bool _started;
    private bool _stopped;
    private bool _disposed;
    private CancellationTokenSource? _cts;
    private Task? _loopTask;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxDeliveryService{TDbContext}"/> class.
    /// </summary>
    /// <param name="scopeFactory">Factory creating a fresh DI scope per poll cycle.</param>
    /// <param name="options">Validated EF Core outbox/inbox options for <typeparamref name="TDbContext"/>.</param>
    /// <param name="dispatcher">Raw transport dispatcher sending pre-serialized envelopes.</param>
    /// <param name="signal">Async wakeup signal notifying when new outbox rows are committed.</param>
    /// <param name="timeProvider">The <see cref="TimeProvider"/> controlling scheduling and timestamps.</param>
    /// <param name="logger">Structured logger.</param>
    public OutboxDeliveryService(
        IServiceScopeFactory scopeFactory,
        EfCoreOutboxOptions<TDbContext> options,
        IRawBrokerTransportDispatcher dispatcher,
        OutboxDeliverySignal<TDbContext> signal,
        TimeProvider timeProvider,
        ILogger<OutboxDeliveryService<TDbContext>> logger)
    {
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _scopeFactory = scopeFactory;
        _options = options.Options;
        _dispatcher = dispatcher;
        _signal = signal;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        lock (_lifecycleLock)
        {
            if (_started || _stopped || _disposed)
            {
                return;
            }

            _started = true;
        }

        try
        {
            await using (AsyncServiceScope scope = _scopeFactory.CreateAsyncScope())
            {
                TDbContext dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
                EfCoreRelationalMetadataHelper.EnsureModelConfigured<TDbContext>(dbContext);
            }

            lock (_lifecycleLock)
            {
                if (_stopped || _disposed)
                {
                    return;
                }

                _cts = new CancellationTokenSource();
                _loopTask = RunLoopAsync(_cts.Token);
            }
        }
        catch
        {
            lock (_lifecycleLock)
            {
                _started = false;
            }

            throw;
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        CancellationTokenSource? cts;
        Task? loopTask;

        lock (_lifecycleLock)
        {
            if (_stopped)
            {
                return;
            }

            _stopped = true;
            cts = _cts;
            loopTask = _loopTask;
        }

        bool cancelRequested = false;
        if (cts is not null)
        {
            try
            {
                await cts.CancelAsync().ConfigureAwait(false);
                cancelRequested = true;
            }
            catch (ObjectDisposedException)
            {
                cancelRequested = true;
            }
        }

        if (loopTask is not null)
        {
            try
            {
                await loopTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancelRequested && !cancellationToken.IsCancellationRequested)
            {
            }
        }
    }

    /// <inheritdoc />
    public async Task<int> DeliverNextBatchAsync(CancellationToken cancellationToken = default)
    {
        await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
        EfCoreOutboxStore<TDbContext> store = scope.ServiceProvider.GetRequiredService<EfCoreOutboxStore<TDbContext>>();

        var lockId = Guid.CreateVersion7();
        IReadOnlyList<OutboxMessageRecord> claimed = await store.ClaimBatchAsync(
            lockId,
            _options.QueryMessageLimit,
            _timeProvider.GetUtcNow(),
            _options.LockDuration,
            cancellationToken).ConfigureAwait(false);

        if (claimed.Count == 0)
        {
            return 0;
        }

        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> chunks = OutboxDeliveryBatcher.BuildChunks(
            claimed,
            _dispatcher.MaxBatchPayloadBytes);

        int deliveredCount = 0;
        HashSet<string>? missingEndpoints = null;

        for (int chunkIndex = 0; chunkIndex < chunks.Count; chunkIndex++)
        {
            IReadOnlyList<OutboxMessageRecord> chunk = chunks[chunkIndex];
            OutboxOperationKind operationKind = chunk[0].OperationKind;
            long[] chunkSequenceNumbers = ExtractSequenceNumbers(chunk);
            PreparedOutgoingEnvelope[] envelopes = BuildEnvelopes(chunk);
            bool isNonScheduledSend = operationKind == OutboxOperationKind.Send && chunk[0].ScheduledEnqueueTimeUtc is null;
            bool isNonScheduledPublish = operationKind == OutboxOperationKind.Publish && chunk[0].ScheduledEnqueueTimeUtc is null;

            // Preserve per-endpoint FIFO when an earlier Send in this batch targeted a missing endpoint,
            // without blocking unrelated healthy endpoints.
            if (isNonScheduledSend
                && missingEndpoints is not null
                && ContainsAnyMissingEndpoint(chunk, missingEndpoints))
            {
                (int splitDelivered, bool abortBatch) = await DeliverSplitGroupsAsync(
                    store,
                    chunks,
                    chunkIndex,
                    SplitChunkByEndpoint(chunk),
                    OutboxOperationKind.Send,
                    lockId,
                    missingEndpoints,
                    cancellationToken).ConfigureAwait(false);
                deliveredCount += splitDelivered;
                if (abortBatch)
                {
                    return deliveredCount;
                }

                continue;
            }

            try
            {
                if (chunk[0].ScheduledEnqueueTimeUtc is not null)
                {
                    await _dispatcher.ScheduleRawAsync(envelopes[0], cancellationToken).ConfigureAwait(false);
                }
                else if (operationKind == OutboxOperationKind.Send)
                {
                    await _dispatcher.SendRawBatchAsync(envelopes, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await _dispatcher.PublishRawBatchAsync(envelopes, cancellationToken).ConfigureAwait(false);
                }

                await store.MarkDeliveredAsync(
                    chunkSequenceNumbers,
                    lockId,
                    _timeProvider.GetUtcNow(),
                    cancellationToken).ConfigureAwait(false);

                ServiceBrokerOutboxMetrics.RecordOutboxDelivered(operationKind, chunk.Count);
                deliveredCount += chunk.Count;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                long[] undelivered = CollectSequenceNumbersFrom(chunks, chunkIndex);
                await ReleaseLocksOnShutdownAsync(store, undelivered, lockId).ConfigureAwait(false);
                throw;
            }
            catch (EndpointNotFoundException ex)
            {
                if (isNonScheduledSend)
                {
                    missingEndpoints ??= new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                    if (!string.IsNullOrWhiteSpace(ex.EndpointName))
                    {
                        missingEndpoints.Add(ex.EndpointName);
                    }

                    if (HasMultipleDistinctEndpoints(chunk))
                    {
                        (int splitDelivered, bool abortBatch) = await DeliverSplitGroupsAsync(
                            store,
                            chunks,
                            chunkIndex,
                            SplitChunkByEndpoint(chunk),
                            OutboxOperationKind.Send,
                            lockId,
                            missingEndpoints,
                            cancellationToken).ConfigureAwait(false);
                        deliveredCount += splitDelivered;
                        if (abortBatch)
                        {
                            return deliveredCount;
                        }

                        continue;
                    }

                    missingEndpoints.Add(chunk[0].EndpointName);
                }
                else if (isNonScheduledPublish && chunk.Count > 1)
                {
                    // Isolate an unroutable event (e.g., missing alternate endpoint) without blocking
                    // healthy events in the same publish chunk. Never add Publish rows to missingEndpoints.
                    (int splitDelivered, bool abortBatch) = await DeliverSplitGroupsAsync(
                        store,
                        chunks,
                        chunkIndex,
                        SplitChunkIntoSingletons(chunk),
                        OutboxOperationKind.Publish,
                        lockId,
                        missingEndpoints: null,
                        cancellationToken).ConfigureAwait(false);
                    deliveredCount += splitDelivered;
                    if (abortBatch)
                    {
                        return deliveredCount;
                    }

                    continue;
                }

                await RecordSingleChunkFailureAsync(
                    store,
                    chunk,
                    operationKind,
                    chunkSequenceNumbers,
                    lockId,
                    ex,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                await HandleChunkFailureAsync(
                    store,
                    chunks,
                    chunkIndex,
                    operationKind,
                    chunkSequenceNumbers,
                    lockId,
                    ex,
                    cancellationToken).ConfigureAwait(false);

                return deliveredCount;
            }
        }

        return deliveredCount;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        CancellationTokenSource? cts;
        lock (_lifecycleLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            cts = _cts;
            _cts = null;
        }

        if (cts is not null)
        {
            try
            {
                cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

            cts.Dispose();
        }
    }

    internal static TimeSpan ComputeBackoffDelay(
        int attemptNumber,
        TimeSpan baseDelay,
        TimeSpan maxDelay,
        double? jitterFactorOverride = null)
    {
        int exponent = Math.Clamp(attemptNumber - 1, 0, MaxBackoffExponent);
        double rawTicks = baseDelay.Ticks * Math.Pow(2, exponent);
        double cappedTicks = Math.Min(maxDelay.Ticks, rawTicks);
        double jitter = jitterFactorOverride
            ?? (MinJitterFactor + (Random.Shared.NextDouble() * (MaxJitterFactor - MinJitterFactor)));
        double jitteredTicks = Math.Min(maxDelay.Ticks, Math.Max(0, cappedTicks * jitter));
        return TimeSpan.FromTicks((long)Math.Round(jitteredTicks));
    }

    private async Task RunLoopAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                int delivered = await DeliverNextBatchAsync(cancellationToken).ConfigureAwait(false);
                if (delivered == 0)
                {
                    await _signal.WaitAsync(_options.QueryDelay, _timeProvider, cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                OutboxRuntimeLog.DeliveryLoopError(
                    _logger,
                    typeof(TDbContext).Name,
                    ex.GetType().Name,
                    SensitiveDataRedactor.ScrubSecrets(ex.Message));

                try
                {
                    await _signal.WaitAsync(_options.QueryDelay, _timeProvider, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
        }
    }

    private async Task RecordSingleChunkFailureAsync(
        EfCoreOutboxStore<TDbContext> store,
        IReadOnlyList<OutboxMessageRecord> chunk,
        OutboxOperationKind operationKind,
        long[] chunkSequenceNumbers,
        Guid lockId,
        Exception exception,
        CancellationToken cancellationToken)
    {
        int nextAttempt = ComputeNextAttemptNumber(chunk);
        TimeSpan backoff = ComputeBackoffDelay(
            nextAttempt,
            _options.DeliveryRetryBaseDelay,
            _options.DeliveryRetryMaxDelay);
        DateTimeOffset nextAttemptAtUtc = _timeProvider.GetUtcNow().Add(backoff);

        await store.RecordDeliveryFailureAsync(
            chunkSequenceNumbers,
            lockId,
            exception.Message,
            nextAttemptAtUtc,
            cancellationToken).ConfigureAwait(false);

        ServiceBrokerOutboxMetrics.RecordOutboxDeliveryFailure(operationKind, chunk.Count);

        OutboxRuntimeLog.DeliveryChunkFailed(
            _logger,
            typeof(TDbContext).Name,
            chunk.Count,
            operationKind.ToString(),
            nextAttemptAtUtc,
            exception.GetType().Name,
            SensitiveDataRedactor.ScrubSecrets(exception.Message));
    }

    private async Task HandleChunkFailureAsync(
        EfCoreOutboxStore<TDbContext> store,
        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> chunks,
        int chunkIndex,
        OutboxOperationKind operationKind,
        long[] chunkSequenceNumbers,
        Guid lockId,
        Exception exception,
        CancellationToken cancellationToken)
    {
        await RecordSingleChunkFailureAsync(
            store,
            chunks[chunkIndex],
            operationKind,
            chunkSequenceNumbers,
            lockId,
            exception,
            cancellationToken).ConfigureAwait(false);

        long[] unattempted = CollectSequenceNumbersFrom(chunks, chunkIndex + 1);
        if (unattempted.Length > 0)
        {
            await store.ReleaseLockAsync(unattempted, lockId, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task ReleaseLocksOnShutdownAsync(
        EfCoreOutboxStore<TDbContext> store,
        long[] sequenceNumbers,
        Guid lockId)
    {
        if (sequenceNumbers.Length == 0)
        {
            return;
        }

        try
        {
            using var cleanupCts = new CancellationTokenSource(ShutdownLockReleaseTimeout);
            await store.ReleaseLockAsync(sequenceNumbers, lockId, cleanupCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            OutboxRuntimeLog.ShutdownLockReleaseFailed(
                _logger,
                typeof(TDbContext).Name,
                sequenceNumbers.Length,
                ex.GetType().Name,
                SensitiveDataRedactor.ScrubSecrets(ex.Message));
        }
    }

    private async Task<(int DeliveredCount, bool AbortBatch)> DeliverSplitGroupsAsync(
        EfCoreOutboxStore<TDbContext> store,
        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> allChunks,
        int currentChunkIndex,
        List<IReadOnlyList<OutboxMessageRecord>> groups,
        OutboxOperationKind operationKind,
        Guid lockId,
        HashSet<string>? missingEndpoints,
        CancellationToken cancellationToken)
    {
        int delivered = 0;

        for (int groupIndex = 0; groupIndex < groups.Count; groupIndex++)
        {
            IReadOnlyList<OutboxMessageRecord> group = groups[groupIndex];
            string endpointName = group[0].EndpointName;
            long[] groupSequenceNumbers = ExtractSequenceNumbers(group);

            if (missingEndpoints is not null && missingEndpoints.Contains(endpointName))
            {
                var deferredEx = new EndpointNotFoundException(endpointName);
                await RecordSingleChunkFailureAsync(
                    store,
                    group,
                    operationKind,
                    groupSequenceNumbers,
                    lockId,
                    deferredEx,
                    cancellationToken).ConfigureAwait(false);
                continue;
            }

            try
            {
                PreparedOutgoingEnvelope[] groupEnvelopes = BuildEnvelopes(group);
                if (operationKind == OutboxOperationKind.Send)
                {
                    await _dispatcher.SendRawBatchAsync(groupEnvelopes, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await _dispatcher.PublishRawBatchAsync(groupEnvelopes, cancellationToken).ConfigureAwait(false);
                }

                await store.MarkDeliveredAsync(
                    groupSequenceNumbers,
                    lockId,
                    _timeProvider.GetUtcNow(),
                    cancellationToken).ConfigureAwait(false);

                ServiceBrokerOutboxMetrics.RecordOutboxDelivered(operationKind, group.Count);
                delivered += group.Count;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                long[] undelivered = CollectRemainingFromSplitAndChunks(groups, groupIndex, allChunks, currentChunkIndex + 1);
                await ReleaseLocksOnShutdownAsync(store, undelivered, lockId).ConfigureAwait(false);
                throw;
            }
            catch (EndpointNotFoundException ex)
            {
                missingEndpoints?.Add(endpointName);
                await RecordSingleChunkFailureAsync(
                    store,
                    group,
                    operationKind,
                    groupSequenceNumbers,
                    lockId,
                    ex,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                await RecordSingleChunkFailureAsync(
                    store,
                    group,
                    operationKind,
                    groupSequenceNumbers,
                    lockId,
                    ex,
                    cancellationToken).ConfigureAwait(false);

                long[] unattempted = CollectRemainingFromSplitAndChunks(groups, groupIndex + 1, allChunks, currentChunkIndex + 1);
                if (unattempted.Length > 0)
                {
                    await store.ReleaseLockAsync(unattempted, lockId, cancellationToken).ConfigureAwait(false);
                }

                return (delivered, true);
            }
        }

        return (delivered, false);
    }

    private static List<IReadOnlyList<OutboxMessageRecord>> SplitChunkIntoSingletons(IReadOnlyList<OutboxMessageRecord> chunk)
    {
        var singletons = new List<IReadOnlyList<OutboxMessageRecord>>(chunk.Count);
        for (int i = 0; i < chunk.Count; i++)
        {
            singletons.Add([chunk[i]]);
        }

        return singletons;
    }

    private static bool HasMultipleDistinctEndpoints(IReadOnlyList<OutboxMessageRecord> chunk)
    {
        if (chunk.Count <= 1)
        {
            return false;
        }

        string first = chunk[0].EndpointName;
        for (int i = 1; i < chunk.Count; i++)
        {
            if (!string.Equals(chunk[i].EndpointName, first, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ContainsAnyMissingEndpoint(IReadOnlyList<OutboxMessageRecord> chunk, HashSet<string> missingEndpoints)
    {
        for (int i = 0; i < chunk.Count; i++)
        {
            if (missingEndpoints.Contains(chunk[i].EndpointName))
            {
                return true;
            }
        }

        return false;
    }

    private static List<IReadOnlyList<OutboxMessageRecord>> SplitChunkByEndpoint(IReadOnlyList<OutboxMessageRecord> chunk)
    {
        var byEndpoint = new Dictionary<string, List<OutboxMessageRecord>>(StringComparer.OrdinalIgnoreCase);
        var orderedGroups = new List<IReadOnlyList<OutboxMessageRecord>>();

        for (int i = 0; i < chunk.Count; i++)
        {
            OutboxMessageRecord record = chunk[i];
            if (!byEndpoint.TryGetValue(record.EndpointName, out List<OutboxMessageRecord>? group))
            {
                group = [];
                byEndpoint[record.EndpointName] = group;
                orderedGroups.Add(group);
            }

            group.Add(record);
        }

        return orderedGroups;
    }

    private static long[] CollectRemainingFromSplitAndChunks(
        List<IReadOnlyList<OutboxMessageRecord>> splitGroups,
        int startGroupIndex,
        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> allChunks,
        int startChunkIndex)
    {
        int totalCount = 0;
        for (int i = startGroupIndex; i < splitGroups.Count; i++)
        {
            totalCount += splitGroups[i].Count;
        }

        for (int i = startChunkIndex; i < allChunks.Count; i++)
        {
            totalCount += allChunks[i].Count;
        }

        if (totalCount == 0)
        {
            return [];
        }

        var ids = new long[totalCount];
        int offset = 0;
        for (int i = startGroupIndex; i < splitGroups.Count; i++)
        {
            IReadOnlyList<OutboxMessageRecord> group = splitGroups[i];
            for (int j = 0; j < group.Count; j++)
            {
                ids[offset++] = group[j].SequenceNumber;
            }
        }

        for (int i = startChunkIndex; i < allChunks.Count; i++)
        {
            IReadOnlyList<OutboxMessageRecord> chunk = allChunks[i];
            for (int j = 0; j < chunk.Count; j++)
            {
                ids[offset++] = chunk[j].SequenceNumber;
            }
        }

        return ids;
    }

    private static long[] ExtractSequenceNumbers(IReadOnlyList<OutboxMessageRecord> chunk)
    {
        var ids = new long[chunk.Count];
        for (int i = 0; i < chunk.Count; i++)
        {
            ids[i] = chunk[i].SequenceNumber;
        }

        return ids;
    }

    private static long[] CollectSequenceNumbersFrom(
        IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> chunks,
        int startChunkIndex)
    {
        int totalCount = 0;
        for (int i = startChunkIndex; i < chunks.Count; i++)
        {
            totalCount += chunks[i].Count;
        }

        if (totalCount == 0)
        {
            return [];
        }

        var ids = new long[totalCount];
        int offset = 0;
        for (int i = startChunkIndex; i < chunks.Count; i++)
        {
            IReadOnlyList<OutboxMessageRecord> chunk = chunks[i];
            for (int j = 0; j < chunk.Count; j++)
            {
                ids[offset++] = chunk[j].SequenceNumber;
            }
        }

        return ids;
    }

    private static PreparedOutgoingEnvelope[] BuildEnvelopes(IReadOnlyList<OutboxMessageRecord> chunk)
    {
        var envelopes = new PreparedOutgoingEnvelope[chunk.Count];
        for (int i = 0; i < chunk.Count; i++)
        {
            OutboxMessageRecord record = chunk[i];
            BrokerOutgoingOperationKind kind = record.OperationKind == OutboxOperationKind.Send
                ? BrokerOutgoingOperationKind.Send
                : BrokerOutgoingOperationKind.Publish;

            envelopes[i] = new PreparedOutgoingEnvelope(
                MessageId: record.MessageId,
                OperationKind: kind,
                EndpointName: record.EndpointName,
                PartitionKey: record.PartitionKey,
                PrimaryMessageType: record.PrimaryMessageType,
                MessageTypes: record.MessageTypes,
                EnvelopeJsonUtf8: record.EnvelopeJsonUtf8,
                CreatedAtUtc: record.CreatedAtUtc,
                TraceParent: record.TraceParent,
                TraceState: record.TraceState,
                ScheduleTokenId: record.ScheduleTokenId,
                ScheduledEnqueueTimeUtc: record.ScheduledEnqueueTimeUtc);
        }

        return envelopes;
    }

    private static int ComputeNextAttemptNumber(IReadOnlyList<OutboxMessageRecord> chunk)
    {
        int nextAttempt = 1;
        for (int i = 0; i < chunk.Count; i++)
        {
            int candidate = chunk[i].AttemptCount + 1;
            if (candidate > nextAttempt)
            {
                nextAttempt = candidate;
            }
        }

        return nextAttempt;
    }
}
