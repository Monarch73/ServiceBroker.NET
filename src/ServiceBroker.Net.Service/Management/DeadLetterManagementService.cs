using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Dead-letter queue inspection, transactional replay, and purged-removal service
/// (<c>FR-049</c>, <c>NFR-011</c>, <c>ADR-012</c>).
/// </summary>
public sealed class DeadLetterManagementService
{
    private const int SelectiveReceiveBatchSize = 64;
    private const int DeadLetterPurgeBatchSize = 64;
    private const int MaxDeadlockRetries = 3;
    private const string ReplayDispatchSavepointName = "sb_dlq_replay";
    private static readonly TimeSpan ReplayDeadlockMinDelay = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan ReplayDeadlockMaxDelay = TimeSpan.FromMilliseconds(500);

    private static readonly string[] FaultHeadersToStripOnReplay =
    [
        ServiceBrokerHeaders.FaultExceptionType,
        ServiceBrokerHeaders.FaultMessage,
        ServiceBrokerHeaders.FaultStackTrace,
        ServiceBrokerHeaders.FaultTimestamp,
        ServiceBrokerHeaders.FaultHost,
        ServiceBrokerHeaders.RetryCount,
    ];

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IDeadLetterQueueStore _deadLetterQueueStore;
    private readonly IServiceBrokerTransport _transport;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly DeadLetterRouter _deadLetterRouter;
    private readonly IMessageSerializer _serializer;
    private readonly ManagementOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ITemporaryEndpointStore? _temporaryEndpointStore;

    /// <summary>
    /// Initializes a new instance of the <see cref="DeadLetterManagementService"/> class.
    /// </summary>
    public DeadLetterManagementService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        IBrokerTransactionFactory transactionFactory,
        IDeadLetterQueueStore deadLetterQueueStore,
        IServiceBrokerTransport transport,
        ServiceBrokerSystemMessageHandler systemHandler,
        DeadLetterRouter deadLetterRouter,
        IMessageSerializer serializer,
        IOptions<ManagementOptions>? options = null,
        TimeProvider? timeProvider = null,
        ITemporaryEndpointStore? temporaryEndpointStore = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(deadLetterQueueStore);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        ArgumentNullException.ThrowIfNull(serializer);

        _topologyStateProvider = topologyStateProvider;
        _dispatcher = dispatcher;
        _transactionFactory = transactionFactory;
        _deadLetterQueueStore = deadLetterQueueStore;
        _transport = transport;
        _systemHandler = systemHandler;
        _deadLetterRouter = deadLetterRouter;
        _serializer = serializer;
        _options = options?.Value ?? new ManagementOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _temporaryEndpointStore = temporaryEndpointStore;
    }

    /// <summary>
    /// Non-destructively peeks up to <paramref name="maxCount"/> messages from the endpoint's native DLQ queue
    /// (<c>[sb].[q_{endpoint}_dlq]</c>), strictly redacting raw payloads unless <see cref="ManagementOptions.EnablePayloadInspection"/> is enabled
    /// (<c>FR-049</c>, <c>NFR-011</c>, <c>ADR-012</c>).
    /// </summary>
    public Task<DeadLetterPeekResponse> PeekDeadLettersAsync(
        string endpointName,
        int? maxCount = null,
        CancellationToken cancellationToken = default) =>
        PeekDeadLettersAsync(endpointName, maxCount, payloadInspectionAuthorized: true, cancellationToken);

    /// <summary>
    /// Non-destructively peeks up to <paramref name="maxCount"/> messages from the endpoint's native DLQ queue
    /// (<c>[sb].[q_{endpoint}_dlq]</c>), strictly redacting raw payloads unless both
    /// <see cref="ManagementOptions.EnablePayloadInspection"/> and <paramref name="payloadInspectionAuthorized"/> are <see langword="true"/>
    /// (<c>FR-049</c>, <c>NFR-011</c>, <c>ADR-012</c>).
    /// </summary>
    public Task<DeadLetterPeekResponse> PeekDeadLettersAsync(
        string endpointName,
        int? maxCount,
        bool payloadInspectionAuthorized,
        CancellationToken cancellationToken = default) =>
        PeekDeadLettersAsync(endpointName, maxCount, payloadInspectionAuthorized, query: null, cancellationToken);

    /// <summary>
    /// Non-destructively peeks matching messages from the endpoint's native DLQ queue
    /// (<c>[sb].[q_{endpoint}_dlq]</c>), bounded by <see cref="ManagementOptions.MaxDeadLetterScanCount"/> and
    /// <see cref="ManagementOptions.MaxDeadLetterScanBytes"/>, strictly redacting raw payloads unless both
    /// <see cref="ManagementOptions.EnablePayloadInspection"/> and <paramref name="payloadInspectionAuthorized"/> are <see langword="true"/>.
    /// </summary>
    public async Task<DeadLetterPeekResponse> PeekDeadLettersAsync(
        string endpointName,
        int? maxCount,
        bool payloadInspectionAuthorized,
        DeadLetterPeekQuery? query,
        CancellationToken cancellationToken = default)
    {
        bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        DeadLetterEntryFilter filter = DeadLetterEntryFilter.CreateForPeek(query);
        int requestedCount = maxCount ?? _options.DefaultDeadLetterPeekCount;
        int clampedMax = Math.Clamp(requestedCount, 1, _options.MaxDeadLetterPeekCount);
        int maxScanCount = Math.Max(1, _options.MaxDeadLetterScanCount);
        long maxScanBytes = Math.Max(1L, _options.MaxDeadLetterScanBytes);
        string dlqQueueName = TopologyModel.FormatEndpointDeadLetterQueueName(validEndpoint);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        await EnsureDeadLetterQueueEnabledForEndpointAsync(model.SchemaName, validEndpoint, cancellationToken)
            .ConfigureAwait(false);

        Func<DeadLetterQueueEntry, bool>? predicate = filter.HasAnyFilter
            ? entry => filter.MatchesPeek(TryDeserializeDlq(entry.MessageBody), validEndpoint)
            : null;

        DeadLetterPeekBatch peekBatch = await _deadLetterQueueStore
            .PeekAsync(
                model.SchemaName,
                dlqQueueName,
                model.DlqMessageTypeUri,
                clampedMax,
                maxScanCount,
                maxScanBytes,
                predicate,
                cancellationToken)
            .ConfigureAwait(false);

        var items = new List<DeadLetterSummaryDto>(peekBatch.Entries.Count);
        foreach (DeadLetterQueueEntry entry in peekBatch.Entries)
        {
            items.Add(MapDeadLetterToSummaryDto(
                entry.ConversationHandle,
                entry.MessageSequenceNumber,
                entry.MessageBody,
                effectiveInspection,
                validEndpoint,
                _timeProvider));
        }

        return new DeadLetterPeekResponse(
            EndpointName: validEndpoint,
            PayloadInspectionEnabled: effectiveInspection,
            Count: items.Count,
            Messages: items,
            ScannedCount: peekBatch.ScannedCount,
            HasMore: peekBatch.HasMore);
    }

    /// <summary>
    /// Transactionally replays matching valid dead-letter messages from <c>[sb].[q_{endpoint}_dlq]</c> back to the
    /// resolved target endpoint inside a single SQL transaction, stripping fault headers, incrementing
    /// <c>sb-dlq-replay-count</c>, and preserving corrupt or unselected messages verbatim in original FIFO order
    /// (<c>FR-049</c>, <c>SPEC-08</c> §5).
    /// </summary>
    public async Task<DeadLetterReplayResponse> ReplayDeadLettersAsync(
        string endpointName,
        DeadLetterReplayRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "DLQ replay");

        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        request ??= new DeadLetterReplayRequest();
        DeadLetterEntryFilter filter = DeadLetterEntryFilter.CreateForReplay(request);
        string? explicitTargetEndpoint = ValidateExplicitTargetEndpoint(request.TargetEndpoint);
        int clampedMax = Math.Clamp(request.MaxCount, 1, _options.MaxDeadLetterReplayCount);
        int maxScanCount = Math.Max(1, _options.MaxDeadLetterScanCount);
        long maxScanBytes = Math.Max(1L, _options.MaxDeadLetterScanBytes);

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        await EnsureDeadLetterQueueEnabledForEndpointAsync(model.SchemaName, validEndpoint, cancellationToken)
            .ConfigureAwait(false);
        EndpointTopologyModel endpointModel = TopologyModel.BuildEndpointModel(
            model.ServicePrefix,
            validEndpoint,
            enableNativePoisonMessageHandling: false);
        string? explicitTargetServiceUri = await VerifyTargetEndpointExistsAsync(
            model,
            explicitTargetEndpoint,
            cancellationToken).ConfigureAwait(false);

        // Single non-destructive pre-flight scan: avoids opening RECEIVE when nothing matches
        // and (when no explicit target is set) checks distinct destination services up front so
        // missing targets never trigger 5 consecutive RECEIVE rollbacks on q_{endpoint}_dlq.
        int preflightUnparseableCount = 0;
        int preflightMatchingCount = 0;
        HashSet<string>? existingTargetUris = null;
        HashSet<string>? missingTargetUris = null;

        if (explicitTargetServiceUri is not null)
        {
            DeadLetterPeekBatch preflight = await _deadLetterQueueStore
                .PeekAsync(
                    model.SchemaName,
                    endpointModel.DeadLetterQueueName,
                    model.DlqMessageTypeUri,
                    maxMatches: 1,
                    maxScanCount: maxScanCount,
                    maxScanBytes: maxScanBytes,
                    predicate: entry =>
                    {
                        DeadLetterEnvelope? dlq = TryDeserializeDlq(entry.MessageBody);
                        if (dlq?.OriginalEnvelope is null)
                        {
                            preflightUnparseableCount++;
                            return false;
                        }

                        return filter.MatchesReplay(dlq, validEndpoint);
                    },
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            if (preflight.Entries.Count == 0)
            {
                return new DeadLetterReplayResponse(
                    EndpointName: validEndpoint,
                    ReplayedCount: 0,
                    SkippedUnparseableCount: preflightUnparseableCount,
                    ReplayedMessageIds: [],
                    ScannedCount: preflight.ScannedCount,
                    SkippedCount: preflight.ScannedCount,
                    TargetEndpoint: explicitTargetEndpoint,
                    SkippedMissingTargetCount: 0,
                    MissingTargetEndpoints: []);
            }
        }
        else
        {
            var distinctTargetUris = new List<string>();
            var distinctTargetUriSet = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            DeadLetterPeekBatch preflight = await _deadLetterQueueStore
                .PeekAsync(
                    model.SchemaName,
                    endpointModel.DeadLetterQueueName,
                    model.DlqMessageTypeUri,
                    maxMatches: 1,
                    maxScanCount: maxScanCount,
                    maxScanBytes: maxScanBytes,
                    predicate: entry =>
                    {
                        DeadLetterEnvelope? dlq = TryDeserializeDlq(entry.MessageBody);
                        if (dlq?.OriginalEnvelope is null)
                        {
                            preflightUnparseableCount++;
                            return false;
                        }

                        if (!filter.MatchesReplay(dlq, validEndpoint))
                        {
                            return false;
                        }

                        preflightMatchingCount++;
                        string targetUri = ResolveReplayTargetServiceUri(
                            model,
                            endpointModel,
                            explicitTargetServiceUri: null,
                            dlq);
                        if (distinctTargetUriSet.Add(targetUri))
                        {
                            distinctTargetUris.Add(targetUri);
                        }

                        return false;
                    },
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            if (preflightMatchingCount == 0)
            {
                return new DeadLetterReplayResponse(
                    EndpointName: validEndpoint,
                    ReplayedCount: 0,
                    SkippedUnparseableCount: preflightUnparseableCount,
                    ReplayedMessageIds: [],
                    ScannedCount: preflight.ScannedCount,
                    SkippedCount: preflight.ScannedCount,
                    TargetEndpoint: null,
                    SkippedMissingTargetCount: 0,
                    MissingTargetEndpoints: []);
            }

            existingTargetUris = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            missingTargetUris = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            await _transactionFactory
                .ExecuteAutonomousAsync(
                    async (checkTx, ct) =>
                    {
                        for (int i = 0; i < distinctTargetUris.Count; i++)
                        {
                            string uri = distinctTargetUris[i];
                            bool exists = await _deadLetterQueueStore
                                .ServiceExistsAsync(checkTx, uri, ct)
                                .ConfigureAwait(false);
                            if (exists)
                            {
                                existingTargetUris.Add(uri);
                            }
                            else
                            {
                                missingTargetUris.Add(uri);
                            }
                        }
                    },
                    cancellationToken)
                .ConfigureAwait(false);

            if (existingTargetUris.Count == 0)
            {
                string firstMissingUri = distinctTargetUris[0];
                throw new EndpointNotFoundException(
                    ExtractTargetEndpointDisplayName(firstMissingUri),
                    firstMissingUri);
            }
        }

        var replayedIds = new List<Guid>();
        var pendingReplays = new List<PlannedReplaySend>();
        int skippedUnparseable = 0;
        int skippedMissingTargetCount = 0;
        var skippedMissingTargetEndpoints = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        DateTimeOffset now = _timeProvider.GetUtcNow();

        SelectiveReceiveResult result = await ExecuteSelectiveReceiveAsync(
            model,
            endpointModel,
            clampedMax,
            maxScanCount,
            maxScanBytes,
            preflightPredicate: static _ => true,
            processEntry: async (txContext, raw, ct) =>
            {
                DeadLetterEnvelope? dlqEnvelope = TryDeserializeDlq(raw.MessageBody);
                if (dlqEnvelope?.OriginalEnvelope is null)
                {
                    skippedUnparseable++;
                    return false;
                }

                if (!filter.MatchesReplay(dlqEnvelope, validEndpoint))
                {
                    return false;
                }

                string entryTargetServiceUri = ResolveReplayTargetServiceUri(
                    model,
                    endpointModel,
                    explicitTargetServiceUri,
                    dlqEnvelope);

                if (missingTargetUris is not null && existingTargetUris is not null)
                {
                    if (!existingTargetUris.Contains(entryTargetServiceUri)
                        && !missingTargetUris.Contains(entryTargetServiceUri))
                    {
                        bool exists = await _deadLetterQueueStore
                            .ServiceExistsAsync(txContext, entryTargetServiceUri, ct)
                            .ConfigureAwait(false);
                        if (exists)
                        {
                            existingTargetUris.Add(entryTargetServiceUri);
                        }
                        else
                        {
                            missingTargetUris.Add(entryTargetServiceUri);
                        }
                    }

                    if (missingTargetUris.Contains(entryTargetServiceUri))
                    {
                        skippedMissingTargetCount++;
                        skippedMissingTargetEndpoints.Add(ExtractTargetEndpointDisplayName(entryTargetServiceUri));
                        return false;
                    }
                }

                MessageEnvelope cleanEnvelope = PrepareReplayedEnvelope(
                    dlqEnvelope.OriginalEnvelope,
                    dlqEnvelope.OriginalEndpoint,
                    now);
                ReadOnlyMemory<byte> replayedBytes = _serializer.SerializeEnvelope(cleanEnvelope);
                cleanEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.PartitionKey, out string? partitionKey);

                pendingReplays.Add(new PlannedReplaySend(entryTargetServiceUri, replayedBytes, partitionKey));
                replayedIds.Add(cleanEnvelope.MessageId);
                return true;
            },
            onBeforeAttempt: () =>
            {
                pendingReplays.Clear();
                replayedIds.Clear();
                skippedUnparseable = 0;
                skippedMissingTargetCount = 0;
                skippedMissingTargetEndpoints.Clear();
            },
            pendingReplays: pendingReplays,
            skipPreflight: true,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        return new DeadLetterReplayResponse(
            EndpointName: validEndpoint,
            ReplayedCount: result.MatchedCount,
            SkippedUnparseableCount: skippedUnparseable,
            ReplayedMessageIds: replayedIds,
            ScannedCount: result.ScannedCount,
            SkippedCount: result.ScannedCount - result.MatchedCount,
            TargetEndpoint: explicitTargetEndpoint,
            SkippedMissingTargetCount: skippedMissingTargetCount,
            MissingTargetEndpoints: skippedMissingTargetEndpoints.Count == 0
                ? []
                : [.. skippedMissingTargetEndpoints.OrderBy(static s => s, StringComparer.OrdinalIgnoreCase)]);
    }

    /// <summary>
    /// Transactionally purges messages from <c>[sb].[q_{endpoint}_dlq]</c> (<c>FR-049</c>).
    /// Requires explicit confirmation (<c>Confirm = true</c>) and <c>ReadOnlyMode = false</c>.
    /// </summary>
    public async Task<DeadLetterPurgeResponse> PurgeDeadLettersAsync(
        string endpointName,
        DeadLetterPurgeRequest? request,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "DLQ purge");

        if (request is null || !request.Confirm)
        {
            throw new ManagementOperationValidationException("DLQ purge requires explicit confirmation (confirm = true).");
        }

        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        DeadLetterEntryFilter filter = DeadLetterEntryFilter.CreateForPurge(request);
        int clampedMax = Math.Clamp(request.MaxCount, 1, _options.MaxDeadLetterPurgeCount);
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        await EnsureDeadLetterQueueEnabledForEndpointAsync(model.SchemaName, validEndpoint, cancellationToken)
            .ConfigureAwait(false);
        EndpointTopologyModel endpointModel = TopologyModel.BuildEndpointModel(
            model.ServicePrefix,
            validEndpoint,
            enableNativePoisonMessageHandling: false);

        if (!filter.HasAnyFilter)
        {
            int fastPurged = await PurgeUnfilteredAsync(
                model.SchemaName,
                endpointModel.DeadLetterQueueName,
                clampedMax,
                cancellationToken).ConfigureAwait(false);
            return new DeadLetterPurgeResponse(
                EndpointName: validEndpoint,
                PurgedCount: fastPurged,
                ScannedCount: fastPurged,
                SkippedCount: 0);
        }

        int maxScanCount = Math.Max(1, _options.MaxDeadLetterScanCount);
        long maxScanBytes = Math.Max(1L, _options.MaxDeadLetterScanBytes);
        HashSet<DeadLetterQueueEntryKey>? foundKeys = filter.HasExactQueueKeySelection
            ? new HashSet<DeadLetterQueueEntryKey>(filter.ExactQueueKeyCount)
            : null;
        bool allExactKeysFound = false;

        SelectiveReceiveResult result = await ExecuteSelectiveReceiveAsync(
            model,
            endpointModel,
            clampedMax,
            maxScanCount,
            maxScanBytes,
            preflightPredicate: entry => filter.MatchesPurge(
                new DeadLetterQueueEntryKey(entry.ConversationHandle, entry.MessageSequenceNumber),
                TryDeserializeDlq(entry.MessageBody),
                validEndpoint),
            processEntry: (_, raw, _) =>
            {
                var entryKey = new DeadLetterQueueEntryKey(raw.ConversationHandle, raw.MessageSequenceNumber);
                DeadLetterEnvelope? parsed = TryDeserializeDlq(raw.MessageBody);

                if (foundKeys is not null && filter.ContainsQueueEntryKey(entryKey))
                {
                    foundKeys.Add(entryKey);
                    if (foundKeys.Count >= filter.ExactQueueKeyCount)
                    {
                        allExactKeysFound = true;
                    }
                }

                return Task.FromResult(filter.MatchesPurge(entryKey, parsed, validEndpoint));
            },
            shouldStop: () => allExactKeysFound,
            onBeforeAttempt: () =>
            {
                foundKeys?.Clear();
                allExactKeysFound = false;
            },
            cancellationToken: cancellationToken).ConfigureAwait(false);

        return new DeadLetterPurgeResponse(
            EndpointName: validEndpoint,
            PurgedCount: result.MatchedCount,
            ScannedCount: result.ScannedCount,
            SkippedCount: result.ScannedCount - result.MatchedCount);
    }

    private readonly record struct SelectiveReceiveResult(
        int MatchedCount,
        int ScannedCount,
        bool ExecutedWriteTransaction);

    private readonly record struct PlannedReplaySend(
        string TargetServiceUri,
        ReadOnlyMemory<byte> PayloadBytes,
        string? PartitionKey);

    private async Task<SelectiveReceiveResult> ExecuteSelectiveReceiveAsync(
        ITopologyModel model,
        EndpointTopologyModel endpointModel,
        int maxMatches,
        int maxScanCount,
        long maxScanBytes,
        Func<DeadLetterQueueEntry, bool> preflightPredicate,
        Func<IBrokerTransactionContext, ReceivedBrokerMessage, CancellationToken, Task<bool>> processEntry,
        Func<bool>? shouldStop = null,
        Action? onBeforeAttempt = null,
        List<PlannedReplaySend>? pendingReplays = null,
        bool skipPreflight = false,
        CancellationToken cancellationToken = default)
    {
        string dlqQueueName = endpointModel.DeadLetterQueueName;

        if (!skipPreflight)
        {
            // Non-destructive read-only pre-flight scan avoids opening a RECEIVE transaction when zero
            // entries match, preventing sequence churn and SQL POISON_MESSAGE_HANDLING trips.
            DeadLetterPeekBatch preflight = await _deadLetterQueueStore
                .PeekAsync(
                    model.SchemaName,
                    dlqQueueName,
                    model.DlqMessageTypeUri,
                    maxMatches: 1,
                    maxScanCount: maxScanCount,
                    maxScanBytes: maxScanBytes,
                    predicate: preflightPredicate,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            if (preflight.Entries.Count == 0)
            {
                return new SelectiveReceiveResult(0, preflight.ScannedCount, ExecutedWriteTransaction: false);
            }
        }

        for (int attempt = 0; ; attempt++)
        {
            onBeforeAttempt?.Invoke();
            int matched = 0;
            int scanned = 0;
            long scannedBytes = 0;
            bool budgetExceeded = false;
            bool savepointCreated = false;
            var preservedRawBodies = new List<ReadOnlyMemory<byte>>();
            var allReceivedAppBodies = new List<ReadOnlyMemory<byte>>();

            await using IBrokerTransactionContext txContext = await _transactionFactory
                .BeginTransactionAsync(cancellationToken)
                .ConfigureAwait(false);

            try
            {
                while (matched < maxMatches && scanned < maxScanCount && !budgetExceeded && shouldStop?.Invoke() != true)
                {
                    IReadOnlyList<ReceivedBrokerMessage> batch = await _transport.ReceiveBatchAsync(
                        txContext,
                        model.SchemaName,
                        dlqQueueName,
                        batchSize: SelectiveReceiveBatchSize,
                        waitTimeoutMs: 0,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    if (batch.Count == 0)
                    {
                        break;
                    }

                    // Handle system messages and capture ALL application message bodies in FIFO order
                    // before invoking processEntry so a permanent error mid-batch can requeue every entry.
                    var batchAppMessages = new List<ReceivedBrokerMessage>(batch.Count);
                    for (int i = 0; i < batch.Count; i++)
                    {
                        ReceivedBrokerMessage raw = batch[i];
                        if (!await _systemHandler.TryHandleAsync(txContext, raw, cancellationToken: cancellationToken)
                            .ConfigureAwait(false))
                        {
                            batchAppMessages.Add(raw);
                            allReceivedAppBodies.Add(raw.MessageBody);
                        }
                    }

                    for (int i = 0; i < batchAppMessages.Count; i++)
                    {
                        ReceivedBrokerMessage raw = batchAppMessages[i];

                        if (matched >= maxMatches || scanned >= maxScanCount || budgetExceeded || shouldStop?.Invoke() == true)
                        {
                            preservedRawBodies.Add(raw.MessageBody);
                            continue;
                        }

                        long bodyBytes = raw.MessageBody.Length;
                        if (scanned > 0 && (bodyBytes > maxScanBytes || scannedBytes > maxScanBytes - bodyBytes))
                        {
                            budgetExceeded = true;
                            preservedRawBodies.Add(raw.MessageBody);
                            continue;
                        }

                        scanned++;
                        scannedBytes += bodyBytes;

                        if (await processEntry(txContext, raw, cancellationToken).ConfigureAwait(false))
                        {
                            matched++;
                        }
                        else
                        {
                            preservedRawBodies.Add(raw.MessageBody);
                        }
                    }
                }

                if (matched == 0)
                {
                    await txContext.RollbackAsync(cancellationToken).ConfigureAwait(false);
                    return new SelectiveReceiveResult(0, scanned, ExecutedWriteTransaction: true);
                }

                await txContext.SavepointAsync(ReplayDispatchSavepointName, cancellationToken).ConfigureAwait(false);
                savepointCreated = true;

                await DispatchReplaysAndRequeuesAsync(
                    model,
                    endpointModel,
                    txContext,
                    pendingReplays,
                    preservedRawBodies,
                    cancellationToken).ConfigureAwait(false);

                await txContext.CommitAsync(cancellationToken).ConfigureAwait(false);
                return new SelectiveReceiveResult(matched, scanned, ExecutedWriteTransaction: true);
            }
            catch (Exception ex)
            {
                if (ex is EndpointNotFoundException or MessageTooLargeException or MessageSerializationException
                    && allReceivedAppBodies.Count > 0
                    && !cancellationToken.IsCancellationRequested)
                {
                    bool requeuedAndCommitted = await TryRequeueAllAndCommitAsync(
                        model,
                        endpointModel,
                        txContext,
                        savepointCreated,
                        allReceivedAppBodies).ConfigureAwait(false);
                    if (requeuedAndCommitted)
                    {
                        throw;
                    }
                }

                await txContext.SafeRollbackAsync().ConfigureAwait(false);

                if (attempt < MaxDeadlockRetries
                    && SqlTransientErrorDetector.IsDeadlock(ex)
                    && !cancellationToken.IsCancellationRequested)
                {
                    TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                        attempt,
                        ReplayDeadlockMinDelay,
                        ReplayDeadlockMaxDelay,
                        isDeadlock: true);
                    await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                throw;
            }
        }
    }

    private async Task<bool> TryRequeueAllAndCommitAsync(
        ITopologyModel model,
        EndpointTopologyModel endpointModel,
        IBrokerTransactionContext txContext,
        bool savepointCreated,
        List<ReadOnlyMemory<byte>> allReceivedAppBodies)
    {
        try
        {
            if (savepointCreated
                && !await txContext.TryRollbackToSavepointAsync(ReplayDispatchSavepointName, CancellationToken.None)
                    .ConfigureAwait(false))
            {
                return false;
            }

            for (int i = 0; i < allReceivedAppBodies.Count; i++)
            {
                await _deadLetterRouter.RequeueRawDeadLetterAsync(
                    model,
                    endpointModel,
                    txContext,
                    allReceivedAppBodies[i],
                    CancellationToken.None).ConfigureAwait(false);
            }

            await txContext.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    private async Task DispatchReplaysAndRequeuesAsync(
        ITopologyModel model,
        EndpointTopologyModel endpointModel,
        IBrokerTransactionContext txContext,
        List<PlannedReplaySend>? pendingReplays,
        List<ReadOnlyMemory<byte>> preservedRawBodies,
        CancellationToken cancellationToken)
    {
        bool hasReplays = pendingReplays is { Count: > 0 };
        bool hasPreserved = preservedRawBodies.Count > 0;
        if (!hasReplays && !hasPreserved)
        {
            return;
        }

        if (_dispatcher is ICanonicalTransactionDispatcher canonical)
        {
            var builder = new CanonicalSendBatchBuilder();
            if (pendingReplays is not null)
            {
                for (int i = 0; i < pendingReplays.Count; i++)
                {
                    PlannedReplaySend replay = pendingReplays[i];
                    canonical.PlanSend(builder, replay.TargetServiceUri, replay.PayloadBytes, replay.PartitionKey);
                }
            }

            for (int i = 0; i < preservedRawBodies.Count; i++)
            {
                builder.AddSend(
                    endpointModel.DeadLetterServiceUri,
                    slotIndex: 0,
                    model.DlqMessageTypeUri,
                    preservedRawBodies[i],
                    contractUri: model.DlqContractUri);
            }

            CanonicalExecutionStep[] steps = builder.BuildExecutionPlan();
            await canonical
                .ExecuteCanonicalPlanAsync(txContext, steps, onExecutingOwner: null, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        if (pendingReplays is not null && pendingReplays.Count > 0)
        {
            var indexed = new (PlannedReplaySend Replay, int OriginalIndex)[pendingReplays.Count];
            for (int i = 0; i < pendingReplays.Count; i++)
            {
                indexed[i] = (pendingReplays[i], i);
            }

            Array.Sort(indexed, static (left, right) =>
            {
                int targetComparison = StringComparer.OrdinalIgnoreCase.Compare(left.Replay.TargetServiceUri, right.Replay.TargetServiceUri);
                return targetComparison != 0
                    ? targetComparison
                    : left.OriginalIndex.CompareTo(right.OriginalIndex);
            });

            for (int i = 0; i < indexed.Length; i++)
            {
                PlannedReplaySend replay = indexed[i].Replay;
                await _dispatcher
                    .SendOnTransactionAsync(txContext, replay.TargetServiceUri, replay.PayloadBytes, replay.PartitionKey, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        for (int i = 0; i < preservedRawBodies.Count; i++)
        {
            await _deadLetterRouter.RequeueRawDeadLetterAsync(
                model,
                endpointModel,
                txContext,
                preservedRawBodies[i],
                cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<int> PurgeUnfilteredAsync(
        string schemaName,
        string dlqQueueName,
        int clampedMax,
        CancellationToken cancellationToken)
    {
        int purged = 0;

        await using IBrokerTransactionContext txContext = await _transactionFactory
            .BeginTransactionAsync(cancellationToken)
            .ConfigureAwait(false);

        try
        {
            while (purged < clampedMax)
            {
                int take = Math.Min(DeadLetterPurgeBatchSize, clampedMax - purged);
                IReadOnlyList<ReceivedBrokerMessage> batch = await _transport.ReceiveBatchAsync(
                    txContext,
                    schemaName,
                    dlqQueueName,
                    batchSize: take,
                    waitTimeoutMs: 0,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

                if (batch.Count == 0)
                {
                    break;
                }

                foreach (ReceivedBrokerMessage msg in batch)
                {
                    if (!await _systemHandler.TryHandleAsync(txContext, msg, cancellationToken: cancellationToken)
                        .ConfigureAwait(false))
                    {
                        purged++;
                    }
                }
            }

            await txContext.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await txContext.SafeRollbackAsync().ConfigureAwait(false);
            throw;
        }

        return purged;
    }

    private static string? ValidateExplicitTargetEndpoint(string? targetEndpoint)
    {
        if (string.IsNullOrWhiteSpace(targetEndpoint))
        {
            return null;
        }

        try
        {
            return SqlIdentifierValidator.ValidateEndpointName(targetEndpoint.Trim());
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new ManagementOperationValidationException(ex.Message);
        }
    }

    private async Task<string?> VerifyTargetEndpointExistsAsync(
        ITopologyModel model,
        string? explicitTargetEndpoint,
        CancellationToken cancellationToken)
    {
        if (explicitTargetEndpoint is null)
        {
            return null;
        }

        string explicitTargetServiceUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, explicitTargetEndpoint);
        bool existsInTopology = model.Endpoints.Any(e =>
            string.Equals(e.EndpointName, explicitTargetEndpoint, StringComparison.OrdinalIgnoreCase));

        bool existsInSql = await _transactionFactory
            .ExecuteAutonomousAsync(
                (checkTx, ct) => _deadLetterQueueStore.ServiceExistsAsync(checkTx, explicitTargetServiceUri, ct),
                cancellationToken)
            .ConfigureAwait(false);

        if (!existsInSql)
        {
            if (existsInTopology)
            {
                throw new EndpointNotFoundException(explicitTargetEndpoint, explicitTargetServiceUri);
            }

            throw new ManagementOperationValidationException(
                $"Target endpoint '{explicitTargetEndpoint}' does not exist in topology or SQL sys.services.");
        }

        return explicitTargetServiceUri;
    }

    private static string ExtractTargetEndpointDisplayName(string serviceUri) =>
        TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out string? slug)
            ? slug
            : serviceUri;

    private static string ResolveReplayTargetServiceUri(
        ITopologyModel model,
        EndpointTopologyModel fallbackEndpointModel,
        string? explicitTargetServiceUri,
        DeadLetterEnvelope dlqEnvelope)
    {
        if (explicitTargetServiceUri is not null)
        {
            return explicitTargetServiceUri;
        }

        if (!string.IsNullOrWhiteSpace(dlqEnvelope.OriginalEndpoint))
        {
            string trimmedOriginal = dlqEnvelope.OriginalEndpoint.Trim();
            try
            {
                return TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, trimmedOriginal);
            }
            catch (ServiceBrokerConfigurationException)
            {
                // Fall back to the DLQ's own endpoint if the envelope contains an invalid slug.
            }
        }

        return fallbackEndpointModel.ServiceUri;
    }

    /// <summary>
    /// Maps raw DLQ bytes to <see cref="DeadLetterSummaryDto"/>, enforcing <c>NFR-011</c> payload redaction when
    /// <paramref name="includePayload"/> is <see langword="false"/>.
    /// </summary>
    internal static DeadLetterSummaryDto MapDeadLetterToSummaryDto(
        Guid handle,
        long sequenceNumber,
        byte[] body,
        bool includePayload,
        string fallbackEndpoint,
        TimeProvider? timeProvider = null)
    {
        DeadLetterEnvelope? parsed = TryDeserializeDlq(body);
        if (parsed is null)
        {
            return new DeadLetterSummaryDto(
                QueueConversationHandle: handle,
                QueueMessageSequenceNumber: sequenceNumber,
                MessageId: null,
                MessageType: null,
                CorrelationId: null,
                DeadLetteredAtUtc: (timeProvider ?? TimeProvider.System).GetUtcNow(),
                Reason: DeadLetterReason.DeserializationFailed,
                OriginalEndpoint: fallbackEndpoint,
                ExceptionType: typeof(MessageSerializationException).FullName!,
                FaultMessage: "Dead-letter entry could not be deserialized as a canonical DeadLetterEnvelope.",
                RetryAttempts: 0,
                RedeliveryAttempts: 0,
                HostName: string.Empty,
                Headers: null,
                Payload: null,
                RawBodyBase64: includePayload && body.Length > 0 ? Convert.ToBase64String(body) : null,
                PayloadRedacted: !includePayload);
        }

        return new DeadLetterSummaryDto(
            QueueConversationHandle: handle,
            QueueMessageSequenceNumber: sequenceNumber,
            MessageId: parsed.OriginalEnvelope?.MessageId,
            MessageType: parsed.OriginalEnvelope?.MessageType,
            CorrelationId: parsed.OriginalEnvelope?.CorrelationId,
            DeadLetteredAtUtc: parsed.DeadLetteredAt,
            Reason: parsed.Reason,
            OriginalEndpoint: parsed.OriginalEndpoint,
            ExceptionType: parsed.Fault.ExceptionType,
            FaultMessage: SensitiveDataRedactor.ScrubSecrets(parsed.Fault.Message),
            RetryAttempts: parsed.Fault.RetryAttempts,
            RedeliveryAttempts: parsed.Fault.RedeliveryAttempts,
            HostName: parsed.Fault.HostName,
            Headers: ManagementHeaderSanitizer.SanitizeHeadersForDto(parsed.OriginalEnvelope?.Headers, includePayload),
            Payload: includePayload ? parsed.OriginalEnvelope?.Payload : null,
            RawBodyBase64: includePayload ? parsed.RawBodyBase64 : null,
            PayloadRedacted: !includePayload);
    }

    private static MessageEnvelope PrepareReplayedEnvelope(
        MessageEnvelope original,
        string? originalEndpoint,
        DateTimeOffset replayedAtUtc)
    {
        var headers = new Dictionary<string, string>(original.Headers, StringComparer.OrdinalIgnoreCase);
        foreach (string faultHeader in FaultHeadersToStripOnReplay)
        {
            headers.Remove(faultHeader);
        }

        if (!headers.ContainsKey(ServiceBrokerHeaders.OriginalMessageId))
        {
            headers[ServiceBrokerHeaders.OriginalMessageId] = original.MessageId.ToString("D");
        }

        if (!headers.ContainsKey(ServiceBrokerHeaders.OriginalEndpoint)
            && !string.IsNullOrWhiteSpace(originalEndpoint))
        {
            headers[ServiceBrokerHeaders.OriginalEndpoint] = originalEndpoint;
        }

        int currentReplayCount = 0;
        if (headers.TryGetValue(ServiceBrokerHeaders.DeadLetterReplayCount, out string? existingCount)
            && int.TryParse(existingCount, NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsedCount)
            && parsedCount > 0)
        {
            currentReplayCount = parsedCount;
        }

        int nextReplayCount = currentReplayCount == int.MaxValue ? int.MaxValue : currentReplayCount + 1;
        headers[ServiceBrokerHeaders.DeadLetterReplayCount] = nextReplayCount.ToString(CultureInfo.InvariantCulture);
        headers[ServiceBrokerHeaders.RedeliveryCount] = "0";
        headers[ServiceBrokerHeaders.ReplayedAt] = replayedAtUtc.ToString("O", CultureInfo.InvariantCulture);

        return original with { Headers = headers };
    }

    private async Task EnsureDeadLetterQueueEnabledForEndpointAsync(
        string schemaName,
        string endpointName,
        CancellationToken cancellationToken)
    {
        if (_temporaryEndpointStore is null)
        {
            return;
        }

        TemporaryEndpointRecord? tempEndpoint;
        try
        {
            tempEndpoint = await _temporaryEndpointStore
                .GetByNameAsync(schemaName, endpointName, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsInvalidObjectName(ex) || SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            return;
        }

        if (tempEndpoint is not null && !tempEndpoint.HasDeadLetterQueue)
        {
            throw new ManagementResourceNotFoundException(
                $"Dead-letter queue storage is disabled for temporary endpoint '{endpointName}'.");
        }
    }

    private static DeadLetterEnvelope? TryDeserializeDlq(ReadOnlyMemory<byte> body)
    {
        if (body.IsEmpty)
        {
            return null;
        }

        try
        {
            return DeadLetterRouter.DeserializeDeadLetterEnvelope(body);
        }
        catch (Exception ex) when (ex is JsonException or MessageSerializationException)
        {
            return null;
        }
    }
}
