using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages persistent, multi-slot SQL Server Service Broker dialog pools backed by <c>[sb].[DialogPool]</c>
/// (<c>ADR-003</c>, <c>ADR-004</c>, <c>FR-013</c>, <c>FR-022</c>, <c>NFR-002</c>).
/// Supports round-robin unordered concurrency, deterministic <c>XxHash32</c> <c>PartitionKey</c> affinity,
/// graceful dialog rotation via standard <c>END CONVERSATION</c> (strictly zero <c>WITH CLEANUP</c>),
/// and transparent recovery from broken handles and <c>NEW_BROKER</c> restores.
/// </summary>
public sealed partial class DialogPoolManager : IDialogPool, IDisposable
{
    private readonly IDialogPoolStore _store;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly EndpointRoutingResolver _routingResolver;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DialogPoolManager>? _logger;
    private readonly ITSqlDialogPoolStore? _tsqlDialogPoolStore;

    private readonly ConcurrentDictionary<DialogSlotKey, CachedDialogSlot> _slots = new();
    private readonly ConcurrentDictionary<DialogSlotKey, SemaphoreSlim> _slotLocks = new();
    private readonly ConditionalWeakTable<IBrokerTransactionContext, ConcurrentDictionary<DialogSlotKey, CachedDialogSlot>> _transactionSlots = new();
    private readonly ConditionalWeakTable<IBrokerTransactionContext, StrongBox<bool>> _fallbackTransactions = new();
    private readonly SemaphoreSlim _purgeGate = new(1, 1);
    private readonly Lock _brokerGuidLock = new();

    private long _roundRobinCounter;
    private long _rotationCount;
    private long _newBrokerRecoveryCount;
    private Guid _knownBrokerGuid;

    /// <summary>
    /// Initializes a new instance of the <see cref="DialogPoolManager"/> class.
    /// </summary>
    public DialogPoolManager(
        IDialogPoolStore store,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        EndpointRoutingResolver? routingResolver = null,
        ILogger<DialogPoolManager>? logger = null,
        TimeProvider? timeProvider = null,
        ITSqlDialogPoolStore? tsqlDialogPoolStore = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);

        _store = store;
        _transactionFactory = transactionFactory;
        _transport = transport;
        _options = options.Value;
        _routingResolver = routingResolver ?? new EndpointRoutingResolver(options);
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _tsqlDialogPoolStore = tsqlDialogPoolStore;
    }

    /// <summary>Gets the cumulative count of graceful dialog rotations performed by this manager.</summary>
    public long RotationCount => Volatile.Read(ref _rotationCount);

    /// <summary>Gets the cumulative count of <c>NEW_BROKER</c> full-pool purges performed by this manager.</summary>
    public long NewBrokerRecoveryCount => Volatile.Read(ref _newBrokerRecoveryCount);

    /// <summary>
    /// Records the database's current <c>service_broker_guid</c> so subsequent <c>NEW_BROKER</c> resets can be detected.
    /// </summary>
    public async Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default)
    {
        Guid guid = await QueryServiceBrokerGuidAsync(cancellationToken).ConfigureAwait(false);
        if (guid != Guid.Empty)
        {
            SetKnownBrokerGuid(guid);
        }
    }

    /// <summary>
    /// Selects a slot index in <c>[0, effectivePoolSize - 1]</c> using deterministic <c>XxHash32</c> when
    /// <paramref name="partitionKey"/> is supplied, or lock-free round-robin when unordered.
    /// Honors <see cref="EndpointRoutingOptions.DialogPoolSizeOverride"/> when configured for <paramref name="targetServiceOrEndpoint"/> (<c>FR-044</c>).
    /// </summary>
    public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null)
    {
        int poolSize = _routingResolver.ResolveEffectivePoolSize(targetServiceOrEndpoint);
        if (!string.IsNullOrEmpty(partitionKey))
        {
            return PartitionKeyHasher.ComputeSlot(partitionKey, poolSize);
        }

        ulong next = unchecked((ulong)Interlocked.Increment(ref _roundRobinCounter));
        return (int)(next % (ulong)poolSize);
    }

    /// <summary>
    /// Acquires an active pooled dialog handle for <paramref name="targetServiceUri"/> and <paramref name="slotIndex"/>
    /// using an optional explicit Service Broker contract URI (such as <see cref="ITopologyModel.DlqContractUri"/>),
    /// adopting an existing handle from <c>[sb].[DialogPool]</c>, creating a new autonomous dialog, or rotating an expired/full slot.
    /// </summary>
    public async Task<CachedDialogSlot> AcquireSlotAsync(
        ITopologyModel model,
        string targetServiceUri,
        int slotIndex,
        string? contractUri = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

        var key = new DialogSlotKey(model.BusInitiatorServiceUri, targetServiceUri, slotIndex);
        DateTimeOffset now = _timeProvider.GetUtcNow();

        if (_slots.TryGetValue(key, out CachedDialogSlot? cached) && !NeedsRotation(cached, now))
        {
            return cached;
        }

        SemaphoreSlim gate = _slotLocks.GetOrAdd(key, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            now = _timeProvider.GetUtcNow();
            if (_slots.TryGetValue(key, out cached) && !NeedsRotation(cached, now))
            {
                return cached;
            }

            return await LoadOrCreateOrRotateSlotAsync(model, key, cached, contractUri, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            gate.Release();
        }
    }

    /// <inheritdoc />
    public async Task<CachedDialogSlot> AcquireSlotForTransactionAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        string targetServiceUri,
        int slotIndex,
        string? contractUri = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

        var key = new DialogSlotKey(model.BusInitiatorServiceUri, targetServiceUri, slotIndex);
        ConcurrentDictionary<DialogSlotKey, CachedDialogSlot> pinned = _transactionSlots.GetOrCreateValue(transaction);
        if (pinned.TryGetValue(key, out CachedDialogSlot? existing))
        {
            return existing;
        }

        // Fast-path warm cache hit avoids touching SQL or a second connection even on fallback transactions.
        if (_slots.TryGetValue(key, out CachedDialogSlot? cached) && !NeedsRotation(cached, _timeProvider.GetUtcNow()))
        {
            pinned[key] = cached;
            return cached;
        }

        CachedDialogSlot acquired;
        if (_fallbackTransactions.TryGetValue(transaction, out StrongBox<bool>? inFallback) && inFallback.Value)
        {
            CachedDialogSlot? retiring = _slots.TryGetValue(key, out CachedDialogSlot? stale) ? stale : null;
            acquired = await AcquireSlotOnCallerTransactionAsync(
                model,
                transaction,
                pinned,
                key,
                retiring,
                contractUri,
                autonomousFailure: null,
                cancellationToken).ConfigureAwait(false);
        }
        else
        {
            try
            {
                acquired = await AcquireSlotAsync(
                    model,
                    targetServiceUri,
                    slotIndex,
                    contractUri,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (IsSecondConnectionAcquisitionFailure(ex, cancellationToken))
            {
                if (_slots.TryGetValue(key, out CachedDialogSlot? fresh) && !NeedsRotation(fresh, _timeProvider.GetUtcNow()))
                {
                    pinned[key] = fresh;
                    return fresh;
                }

                _fallbackTransactions.GetOrCreateValue(transaction).Value = true;
                CachedDialogSlot? retiring = _slots.TryGetValue(key, out CachedDialogSlot? stale) ? stale : null;
                acquired = await AcquireSlotOnCallerTransactionAsync(
                    model,
                    transaction,
                    pinned,
                    key,
                    retiring,
                    contractUri,
                    ex,
                    cancellationToken).ConfigureAwait(false);
            }
        }

        pinned[key] = acquired;
        return acquired;
    }

    /// <inheritdoc />
    public async Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        string targetServiceUri,
        int slotIndex,
        Guid failedHandle,
        string? contractUri = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

        var key = new DialogSlotKey(model.BusInitiatorServiceUri, targetServiceUri, slotIndex);
        ConcurrentDictionary<DialogSlotKey, CachedDialogSlot> pinned = _transactionSlots.GetOrCreateValue(transaction);

        CachedDialogSlot replacement;
        if (_fallbackTransactions.TryGetValue(transaction, out StrongBox<bool>? inFallback) && inFallback.Value)
        {
            if (_slots.TryGetValue(key, out CachedDialogSlot? existing) && existing.ConversationHandle == failedHandle)
            {
                _slots.TryRemove(key, out _);
            }

            var retiringSlot = new CachedDialogSlot(failedHandle, DateTimeOffset.MinValue, DateTimeOffset.MinValue, 0);
            replacement = await AcquireSlotOnCallerTransactionAsync(
                model,
                transaction,
                pinned,
                key,
                retiringSlot,
                contractUri,
                autonomousFailure: null,
                cancellationToken).ConfigureAwait(false);
        }
        else
        {
            try
            {
                replacement = await RecoverBrokenSlotAsync(
                    model,
                    targetServiceUri,
                    slotIndex,
                    failedHandle,
                    contractUri,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (IsSecondConnectionAcquisitionFailure(ex, cancellationToken))
            {
                if (_slots.TryGetValue(key, out CachedDialogSlot? fresh)
                    && fresh.ConversationHandle != failedHandle
                    && !NeedsRotation(fresh, _timeProvider.GetUtcNow()))
                {
                    pinned[key] = fresh;
                    return fresh;
                }

                _fallbackTransactions.GetOrCreateValue(transaction).Value = true;
                if (_slots.TryGetValue(key, out CachedDialogSlot? existing) && existing.ConversationHandle == failedHandle)
                {
                    _slots.TryRemove(key, out _);
                }

                var retiringSlot = new CachedDialogSlot(failedHandle, DateTimeOffset.MinValue, DateTimeOffset.MinValue, 0);
                replacement = await AcquireSlotOnCallerTransactionAsync(
                    model,
                    transaction,
                    pinned,
                    key,
                    retiringSlot,
                    contractUri,
                    ex,
                    cancellationToken).ConfigureAwait(false);
            }
        }

        pinned[key] = replacement;
        return replacement;
    }

    /// <summary>
    /// Recovers from a closed, errored, or <c>NEW_BROKER</c>-invalidated conversation handle (<c>8426</c>, <c>8429</c>, <c>8462</c>)
    /// using an optional explicit Service Broker contract URI, purging <c>[sb].[DialogPool]</c> if <c>service_broker_guid</c> changed or replacing only the broken slot otherwise.
    /// </summary>
    public async Task<CachedDialogSlot> RecoverBrokenSlotAsync(
        ITopologyModel model,
        string targetServiceUri,
        int slotIndex,
        Guid failedHandle,
        string? contractUri = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

        // 1. Check whether database service_broker_guid changed (ALTER DATABASE ... SET NEW_BROKER; IT-REL-08)
        bool purgedForNewBroker = await CheckAndHandleNewBrokerAsync(model, cancellationToken).ConfigureAwait(false);

        var key = new DialogSlotKey(model.BusInitiatorServiceUri, targetServiceUri, slotIndex);
        SemaphoreSlim gate = _slotLocks.GetOrAdd(key, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (!purgedForNewBroker)
            {
                if (_slots.TryGetValue(key, out CachedDialogSlot? existing) && existing.ConversationHandle == failedHandle)
                {
                    _slots.TryRemove(key, out _);
                }

                await DeletePersistedSlotIfHandleMatchesAsync(model.SchemaName, key, failedHandle, cancellationToken)
                    .ConfigureAwait(false);
            }

            return await LoadOrCreateOrRotateSlotAsync(model, key, retiringSlot: null, contractUri, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>
    /// Sends <paramref name="messageBody"/> over a pooled dialog slot on <paramref name="transaction"/>,
    /// transparently recovering from broken/errored handles and <c>NEW_BROKER</c> resets.
    /// </summary>
    public async Task SendWithRecoveryAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        string targetServiceUri,
        int slotIndex,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        string? contractUri = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUri);

        CachedDialogSlot slot = await AcquireSlotForTransactionAsync(
            model,
            transaction,
            targetServiceUri,
            slotIndex,
            contractUri,
            cancellationToken).ConfigureAwait(false);

        try
        {
            await _transport
                .SendAsync(transaction, slot.ConversationHandle, messageTypeUri, messageBody, cancellationToken)
                .ConfigureAwait(false);

            slot.IncrementMessageCount();
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            CachedDialogSlot replacement = await RecoverBrokenSlotForTransactionAsync(
                model,
                transaction,
                targetServiceUri,
                slotIndex,
                slot.ConversationHandle,
                contractUri,
                cancellationToken).ConfigureAwait(false);

            await _transport
                .SendAsync(transaction, replacement.ConversationHandle, messageTypeUri, messageBody, cancellationToken)
                .ConfigureAwait(false);

            replacement.IncrementMessageCount();
        }
    }

    /// <summary>
    /// Removes a closed or errored conversation handle from the in-memory cache and optionally deletes any matching
    /// row from <c>[sb].[DialogPool]</c> using the caller's active transaction (e.g., <see cref="InitiatorBusCleanerWorker"/>).
    /// </summary>
    public async Task InvalidateHandleAsync(
        string schemaName,
        Guid conversationHandle,
        IBrokerTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        foreach (KeyValuePair<DialogSlotKey, CachedDialogSlot> kvp in _slots)
        {
            if (kvp.Value.ConversationHandle == conversationHandle)
            {
                _slots.TryRemove(kvp);
            }
        }

        if (transaction is not null)
        {
            await _store.DeleteByConversationHandleAsync(transaction, schemaName, conversationHandle, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Evicts all pooled dialog slots targeting <paramref name="targetServiceUri"/>, deletes matching rows
    /// from <c>[sb].[DialogPool]</c>, and closes each distinct handle via standard <c>END CONVERSATION</c>.
    /// </summary>
    public async Task<int> RetireTargetServiceAsync(
        string schemaName,
        string targetServiceUri,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);

        var handlesToClose = new HashSet<Guid>();
        foreach (KeyValuePair<DialogSlotKey, CachedDialogSlot> kvp in _slots)
        {
            if (string.Equals(kvp.Key.TargetService, targetServiceUri, StringComparison.OrdinalIgnoreCase)
                && _slots.TryRemove(kvp))
            {
                if (kvp.Value.ConversationHandle != Guid.Empty)
                {
                    handlesToClose.Add(kvp.Value.ConversationHandle);
                }
            }
        }

        IReadOnlyList<Guid> persistedHandles = await _store
            .DeleteByTargetAndReturnHandlesAsync(schemaName, targetServiceUri, cancellationToken)
            .ConfigureAwait(false);

        foreach (Guid handle in persistedHandles)
        {
            if (handle != Guid.Empty)
            {
                handlesToClose.Add(handle);
            }
        }

        if (_tsqlDialogPoolStore is not null)
        {
            IReadOnlyList<Guid> tsqlHandles = await _tsqlDialogPoolStore
                .DeleteByTargetAndReturnHandlesAsync(schemaName, targetServiceUri, cancellationToken)
                .ConfigureAwait(false);

            foreach (Guid handle in tsqlHandles)
            {
                if (handle != Guid.Empty)
                {
                    handlesToClose.Add(handle);
                }
            }
        }

        if (handlesToClose.Count == 0)
        {
            return 0;
        }

        await _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                foreach (Guid handle in handlesToClose)
                {
                    await _transport
                        .TryEndConversationIgnoringDialogErrorsAsync(tx, handle, ct)
                        .ConfigureAwait(false);
                }
            },
            cancellationToken).ConfigureAwait(false);

        return handlesToClose.Count;
    }

    /// <inheritdoc />
    public async Task<int> PurgeCrossDatabaseDialogsAsync(
        ITopologyModel model,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);

        var excludedRemoteTargets = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach ((string key, EndpointRoutingOptions routeOptions) in _options.EndpointRoutes)
        {
            if (routeOptions.RemoteBrokerInstanceGuid.HasValue)
            {
                excludedRemoteTargets.Add(key);
            }
        }

        try
        {
            IReadOnlyList<Guid> purgedHandles = await _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<Guid>>(
                async (tx, ct) =>
                {
                    var handles = new List<Guid>();
                    IReadOnlyList<Guid> dialogHandles = await _store
                        .DeleteCrossDatabaseDialogsAndReturnHandlesAsync(tx, model.SchemaName, excludedRemoteTargets, ct)
                        .ConfigureAwait(false);
                    foreach (Guid h in dialogHandles)
                    {
                        if (h != Guid.Empty && !handles.Contains(h))
                        {
                            handles.Add(h);
                        }
                    }

                    if (_tsqlDialogPoolStore is not null)
                    {
                        IReadOnlyList<Guid> tsqlHandles = await _tsqlDialogPoolStore
                            .DeleteCrossDatabaseDialogsAndReturnHandlesAsync(tx, model.SchemaName, excludedRemoteTargets, ct)
                            .ConfigureAwait(false);
                        foreach (Guid h in tsqlHandles)
                        {
                            if (h != Guid.Empty && !handles.Contains(h))
                            {
                                handles.Add(h);
                            }
                        }
                    }

                    foreach (Guid h in handles)
                    {
                        await _transport
                            .TryEndConversationIgnoringDialogErrorsAsync(tx, h, ct)
                            .ConfigureAwait(false);
                    }

                    return handles;
                },
                cancellationToken).ConfigureAwait(false);

            if (purgedHandles.Count == 0)
            {
                return 0;
            }

            var evictedSet = new HashSet<Guid>(purgedHandles);
            foreach (KeyValuePair<DialogSlotKey, CachedDialogSlot> kvp in _slots)
            {
                if (evictedSet.Contains(kvp.Value.ConversationHandle))
                {
                    _slots.TryRemove(kvp);
                }
            }

            if (_logger is not null)
            {
                LogCrossDatabaseDialogsPurged(_logger, purgedHandles.Count);
            }

            return purgedHandles.Count;
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            // Least-privilege runtime without VIEW DATABASE STATE cannot inspect sys.conversation_endpoints.
            return 0;
        }
    }

    private bool NeedsRotation(CachedDialogSlot slot, DateTimeOffset utcNow) =>
        utcNow >= slot.ExpiresAtUtc || slot.MessageCount >= _options.MaxMessagesPerDialog;

    private async Task<CachedDialogSlot> LoadOrCreateOrRotateSlotAsync(
        ITopologyModel model,
        DialogSlotKey key,
        CachedDialogSlot? retiringSlot,
        string? contractUri,
        CancellationToken cancellationToken)
    {
        // Autonomous connection + transaction outside any caller SQL transaction (ADR-011 / SPEC-07)
        (CachedDialogSlot slot, bool rotated) = await _transactionFactory.ExecuteAutonomousAsync(
            (tx, ct) => ExecuteLoadOrCreateOrRotateAsync(model, tx, key, retiringSlot, contractUri, ct),
            cancellationToken).ConfigureAwait(false);

        if (rotated)
        {
            Interlocked.Increment(ref _rotationCount);
        }

        _slots[key] = slot;
        return slot;
    }

    private async Task<CachedDialogSlot> AcquireSlotOnCallerTransactionAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        ConcurrentDictionary<DialogSlotKey, CachedDialogSlot> pinned,
        DialogSlotKey key,
        CachedDialogSlot? retiringSlot,
        string? contractUri,
        Exception? autonomousFailure,
        CancellationToken cancellationToken)
    {
        if (_logger is not null)
        {
            LogCallerTransactionFallback(_logger, key.TargetService, key.SlotIndex, autonomousFailure);
        }

        (CachedDialogSlot slot, bool rotated) = await ExecuteLoadOrCreateOrRotateAsync(
            model,
            transaction,
            key,
            retiringSlot,
            contractUri,
            cancellationToken).ConfigureAwait(false);

        if (transaction is ITransactionLifecycleHooks hooks)
        {
            hooks.RegisterSavepointScopedHook(
                onCommitted: () =>
                {
                    _slots.AddOrUpdate(key, slot, (_, existing) => existing.CreatedAtUtc > slot.CreatedAtUtc ? existing : slot);
                    if (rotated)
                    {
                        Interlocked.Increment(ref _rotationCount);
                    }
                },
                onSavepointRollback: () => pinned.TryRemove(key, out _));
        }

        return slot;
    }

    private async Task<(CachedDialogSlot Slot, bool Rotated)> ExecuteLoadOrCreateOrRotateAsync(
        ITopologyModel model,
        IBrokerTransactionContext tx,
        DialogSlotKey key,
        CachedDialogSlot? retiringSlot,
        string? contractUri,
        CancellationToken ct)
    {
        for (int raceAttempt = 0; raceAttempt < 2; raceAttempt++)
        {
            DateTimeOffset now = _timeProvider.GetUtcNow();

            PersistedDialogSlot? persisted = await _store.TryReadActiveSlotForUpdateAsync(
                tx,
                model.SchemaName,
                key.InitiatorService,
                key.TargetService,
                key.SlotIndex,
                ct).ConfigureAwait(false);

            // Adopt persisted handle if it exists, is not the retiring handle, and is still fresh
            bool isRetiringPersisted = retiringSlot is not null
                && persisted is not null
                && persisted.ConversationHandle == retiringSlot.ConversationHandle;
            if (persisted is not null
                && !isRetiringPersisted
                && now < persisted.ExpiresAtUtc
                && persisted.MessageCount < _options.MaxMessagesPerDialog)
            {
                return (
                    new CachedDialogSlot(
                        persisted.ConversationHandle,
                        persisted.CreatedAtUtc,
                        persisted.ExpiresAtUtc,
                        persisted.MessageCount),
                    false);
            }

            // Create a brand-new independent dialog honoring any per-destination FR-044 routing/encryption options
            EndpointRoutingOptions? route = _routingResolver.Resolve(key.TargetService);
            Guid newHandle = await _transport.BeginDialogAsync(
                tx,
                key.InitiatorService,
                key.TargetService,
                contractUri ?? model.MessagingContractUri,
                enableEncryption: route?.EnableDialogEncryption ?? false,
                brokerInstanceSpecifier: route?.RemoteBrokerInstanceGuid?.ToString("D") ?? SqlServiceBrokerTransport.CurrentDatabaseBrokerInstance,
                relatedConversationGroupId: route?.RelatedConversationGroupId,
                cancellationToken: ct).ConfigureAwait(false);

            DateTimeOffset expiresAt = now.Add(_options.MaxDialogAge);

            if (persisted is null)
            {
                bool inserted = await _store.TryInsertSlotAsync(
                    tx,
                    model.SchemaName,
                    key.InitiatorService,
                    key.TargetService,
                    key.SlotIndex,
                    newHandle,
                    now.UtcDateTime,
                    expiresAt.UtcDateTime,
                    messageCount: 0,
                    cancellationToken: ct).ConfigureAwait(false);

                if (inserted)
                {
                    bool retired = false;
                    if (retiringSlot is not null && retiringSlot.ConversationHandle != newHandle)
                    {
                        retired = await _transport
                            .TryEndConversationIgnoringDialogErrorsAsync(tx, retiringSlot.ConversationHandle, ct)
                            .ConfigureAwait(false);
                    }

                    return (new CachedDialogSlot(newHandle, now, expiresAt, 0), retired);
                }

                // Another worker/replica won the cold-slot insert race; end our unused dialog and adopt the winner.
                await _transport
                    .TryEndConversationIgnoringDialogErrorsAsync(tx, newHandle, ct)
                    .ConfigureAwait(false);

                PersistedDialogSlot? winner = await _store.TryReadActiveSlotForUpdateAsync(
                    tx,
                    model.SchemaName,
                    key.InitiatorService,
                    key.TargetService,
                    key.SlotIndex,
                    ct).ConfigureAwait(false);

                if (winner is not null
                    && now < winner.ExpiresAtUtc
                    && winner.MessageCount < _options.MaxMessagesPerDialog
                    && (retiringSlot is null || winner.ConversationHandle != retiringSlot.ConversationHandle))
                {
                    return (
                        new CachedDialogSlot(
                            winner.ConversationHandle,
                            winner.CreatedAtUtc,
                            winner.ExpiresAtUtc,
                            winner.MessageCount),
                        false);
                }

                continue;
            }

            await _store.UpsertSlotAsync(
                tx,
                model.SchemaName,
                key.InitiatorService,
                key.TargetService,
                key.SlotIndex,
                newHandle,
                now.UtcDateTime,
                expiresAt.UtcDateTime,
                messageCount: 0,
                cancellationToken: ct).ConfigureAwait(false);

            // Gracefully retire old dialog using standard END CONVERSATION (never WITH CLEANUP; ADR-003)
            bool didRotate = false;
            Guid? handleToRetire = retiringSlot?.ConversationHandle ?? persisted.ConversationHandle;
            if (handleToRetire.HasValue && handleToRetire.Value != newHandle)
            {
                didRotate = await _transport
                    .TryEndConversationIgnoringDialogErrorsAsync(tx, handleToRetire.Value, ct)
                    .ConfigureAwait(false);
            }

            return (new CachedDialogSlot(newHandle, now, expiresAt, 0), didRotate);
        }

        // Ultra-rare double concurrent delete/re-insert race fallback.
        DateTimeOffset finalNow = _timeProvider.GetUtcNow();
        EndpointRoutingOptions? finalRoute = _routingResolver.Resolve(key.TargetService);
        Guid finalHandle = await _transport.BeginDialogAsync(
            tx,
            key.InitiatorService,
            key.TargetService,
            contractUri ?? model.MessagingContractUri,
            enableEncryption: finalRoute?.EnableDialogEncryption ?? false,
            brokerInstanceSpecifier: finalRoute?.RemoteBrokerInstanceGuid?.ToString("D") ?? SqlServiceBrokerTransport.CurrentDatabaseBrokerInstance,
            relatedConversationGroupId: finalRoute?.RelatedConversationGroupId,
            cancellationToken: ct).ConfigureAwait(false);
        DateTimeOffset finalExpiresAt = finalNow.Add(_options.MaxDialogAge);

        await _store.UpsertSlotAsync(
            tx,
            model.SchemaName,
            key.InitiatorService,
            key.TargetService,
            key.SlotIndex,
            finalHandle,
            finalNow.UtcDateTime,
            finalExpiresAt.UtcDateTime,
            messageCount: 0,
            cancellationToken: ct).ConfigureAwait(false);

        return (new CachedDialogSlot(finalHandle, finalNow, finalExpiresAt, 0), false);
    }

    private static bool IsSecondConnectionAcquisitionFailure(Exception ex, CancellationToken cancellationToken) =>
        !cancellationToken.IsCancellationRequested
        && (ex is InvalidOperationException || SqlTransientErrorDetector.IsTransient(ex));

    private async Task<bool> CheckAndHandleNewBrokerAsync(ITopologyModel model, CancellationToken cancellationToken)
    {
        Guid currentGuid = await QueryServiceBrokerGuidAsync(cancellationToken).ConfigureAwait(false);
        if (currentGuid == Guid.Empty)
        {
            return false;
        }

        Guid knownGuid = GetKnownBrokerGuid();
        if (knownGuid == Guid.Empty)
        {
            SetKnownBrokerGuid(currentGuid);
            return false;
        }

        if (currentGuid == knownGuid)
        {
            return false;
        }

        await _purgeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            Guid previousGuid = GetKnownBrokerGuid();
            if (currentGuid == previousGuid)
            {
                return false;
            }

            await _store.DeleteByInitiatorAsync(model.SchemaName, model.BusInitiatorServiceUri, cancellationToken)
                .ConfigureAwait(false);

            if (_tsqlDialogPoolStore is not null)
            {
                await _tsqlDialogPoolStore.DeleteAllAsync(model.SchemaName, cancellationToken)
                    .ConfigureAwait(false);
            }

            _slots.Clear();
            SetKnownBrokerGuid(currentGuid);
            Interlocked.Increment(ref _newBrokerRecoveryCount);

            if (_logger is not null)
            {
                LogNewBrokerDetected(_logger, previousGuid, currentGuid);
            }

            return true;
        }
        finally
        {
            _purgeGate.Release();
        }
    }

    private Task DeletePersistedSlotIfHandleMatchesAsync(
        string schemaName,
        DialogSlotKey key,
        Guid failedHandle,
        CancellationToken cancellationToken) =>
        _store.DeleteSlotIfHandleMatchesAsync(
            schemaName,
            key.InitiatorService,
            key.TargetService,
            key.SlotIndex,
            failedHandle,
            cancellationToken);

    private Task<Guid> QueryServiceBrokerGuidAsync(CancellationToken cancellationToken) =>
        _store.GetServiceBrokerGuidAsync(cancellationToken);

    private Guid GetKnownBrokerGuid()
    {
        lock (_brokerGuidLock)
        {
            return _knownBrokerGuid;
        }
    }

    private void SetKnownBrokerGuid(Guid guid)
    {
        lock (_brokerGuidLock)
        {
            _knownBrokerGuid = guid;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _purgeGate.Dispose();
        foreach (SemaphoreSlim gate in _slotLocks.Values)
        {
            gate.Dispose();
        }

        _slotLocks.Clear();
        _slots.Clear();
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.NewBrokerDetected,
        Level = LogLevel.Warning,
        Message = "SQL Server service_broker_guid changed from {PreviousGuid} to {CurrentGuid} (NEW_BROKER detected); purged DialogPool and rebuilding fresh dialogs.")]
    private static partial void LogNewBrokerDetected(ILogger logger, Guid previousGuid, Guid currentGuid);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DialogPoolCallerTransactionFallback,
        EventName = "DialogPoolCallerTransactionFallback",
        Level = LogLevel.Warning,
        Message = "Autonomous second connection was unavailable while acquiring dialog slot {SlotIndex} for '{TargetService}'; fell back to caller transaction and deferred caching until commit.")]
    private static partial void LogCallerTransactionFallback(ILogger logger, string targetService, int slotIndex, Exception? exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.CrossDatabasePooledDialogsPurged,
        EventName = "CrossDatabasePooledDialogsPurged",
        Level = LogLevel.Warning,
        Message = "Removed and closed {RemovedCount} pooled dialog(s) that pointed to another database without a configured RemoteBrokerInstanceGuid route.")]
    private static partial void LogCrossDatabaseDialogsPurged(ILogger logger, int removedCount);

    private readonly record struct DialogSlotKey(string InitiatorService, string TargetService, int SlotIndex);
}
