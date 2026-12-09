using System.Collections.Concurrent;
using System.Data;
using System.Transactions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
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
public sealed partial class DialogPoolManager : IDisposable
{
    private const byte ActiveDialogState = 1;

    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DialogPoolManager>? _logger;

    private readonly ConcurrentDictionary<DialogSlotKey, CachedDialogSlot> _slots = new();
    private readonly ConcurrentDictionary<DialogSlotKey, SemaphoreSlim> _slotLocks = new();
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
        ISqlConnectionFactory connectionFactory,
        IServiceBrokerTransport transport,
        SqlServerTransportOptions options,
        ILogger<DialogPoolManager>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);

        _connectionFactory = connectionFactory;
        _transport = transport;
        _options = options;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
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
        int poolSize = ResolveEffectivePoolSize(targetServiceOrEndpoint);
        if (!string.IsNullOrEmpty(partitionKey))
        {
            return PartitionKeyHasher.ComputeSlot(partitionKey, poolSize);
        }

        ulong next = unchecked((ulong)Interlocked.Increment(ref _roundRobinCounter));
        return (int)(next % (ulong)poolSize);
    }

    /// <summary>
    /// Resolves any configured <see cref="EndpointRoutingOptions"/> matching a logical endpoint name or full Service Broker URI.
    /// </summary>
    public EndpointRoutingOptions? ResolveRoutingOptions(string? targetServiceOrEndpoint)
    {
        if (string.IsNullOrWhiteSpace(targetServiceOrEndpoint) || _options.EndpointRoutes.Count == 0)
        {
            return null;
        }

        if (_options.EndpointRoutes.TryGetValue(targetServiceOrEndpoint, out EndpointRoutingOptions? exact))
        {
            return exact;
        }

        if (TopologyModel.TryExtractEndpointSlugFromServiceUri(targetServiceOrEndpoint, out string? slug)
            && _options.EndpointRoutes.TryGetValue(slug, out EndpointRoutingOptions? bySlug))
        {
            return bySlug;
        }

        return null;
    }

    private int ResolveEffectivePoolSize(string? targetServiceOrEndpoint)
    {
        EndpointRoutingOptions? route = ResolveRoutingOptions(targetServiceOrEndpoint);
        int raw = route?.DialogPoolSizeOverride ?? _options.DialogPoolSize;
        return Math.Clamp(
            raw,
            ServiceBrokerServiceDefaults.MinDialogPoolSize,
            ServiceBrokerServiceDefaults.MaxDialogPoolSize);
    }

    /// <summary>
    /// Acquires an active pooled dialog handle for <paramref name="targetServiceUri"/> and <paramref name="slotIndex"/>,
    /// adopting an existing handle from <c>[sb].[DialogPool]</c>, creating a new autonomous dialog, or rotating an expired/full slot.
    /// </summary>
    public Task<CachedDialogSlot> AcquireSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        CancellationToken cancellationToken = default) =>
        AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri: null, cancellationToken);

    /// <summary>
    /// Acquires an active pooled dialog handle for <paramref name="targetServiceUri"/> and <paramref name="slotIndex"/>
    /// using an explicit Service Broker contract URI (such as <see cref="TopologyModel.DlqContractUri"/>),
    /// adopting an existing handle from <c>[sb].[DialogPool]</c>, creating a new autonomous dialog, or rotating an expired/full slot.
    /// </summary>
    public async Task<CachedDialogSlot> AcquireSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        string? contractUri,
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

    /// <summary>
    /// Recovers from a closed, errored, or <c>NEW_BROKER</c>-invalidated conversation handle (<c>8426</c>, <c>8429</c>, <c>8462</c>),
    /// purging <c>[sb].[DialogPool]</c> if <c>service_broker_guid</c> changed or replacing only the broken slot otherwise.
    /// </summary>
    public Task<CachedDialogSlot> RecoverBrokenSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        Guid failedHandle,
        CancellationToken cancellationToken = default) =>
        RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri: null, cancellationToken);

    /// <summary>
    /// Recovers from a closed, errored, or <c>NEW_BROKER</c>-invalidated conversation handle (<c>8426</c>, <c>8429</c>, <c>8462</c>)
    /// using an explicit Service Broker contract URI, purging <c>[sb].[DialogPool]</c> if <c>service_broker_guid</c> changed or replacing only the broken slot otherwise.
    /// </summary>
    public async Task<CachedDialogSlot> RecoverBrokenSlotAsync(
        TopologyModel model,
        string targetServiceUri,
        int slotIndex,
        Guid failedHandle,
        string? contractUri,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);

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
        TopologyModel model,
        SqlConnection connection,
        SqlTransaction transaction,
        string targetServiceUri,
        int slotIndex,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        string? contractUri = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUri);

        CachedDialogSlot slot = await AcquireSlotAsync(
            model,
            targetServiceUri,
            slotIndex,
            contractUri,
            cancellationToken).ConfigureAwait(false);

        try
        {
            await _transport
                .SendAsync(connection, transaction, slot.ConversationHandle, messageTypeUri, messageBody, cancellationToken)
                .ConfigureAwait(false);

            slot.IncrementMessageCount();
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            CachedDialogSlot replacement = await RecoverBrokenSlotAsync(
                model,
                targetServiceUri,
                slotIndex,
                slot.ConversationHandle,
                contractUri,
                cancellationToken).ConfigureAwait(false);

            await _transport
                .SendAsync(connection, transaction, replacement.ConversationHandle, messageTypeUri, messageBody, cancellationToken)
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
        SqlConnection? connection = null,
        SqlTransaction? transaction = null,
        CancellationToken cancellationToken = default)
    {
        foreach (KeyValuePair<DialogSlotKey, CachedDialogSlot> kvp in _slots)
        {
            if (kvp.Value.ConversationHandle == conversationHandle)
            {
                _slots.TryRemove(kvp);
            }
        }

        if (connection is not null && transaction is not null)
        {
            string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);
            await using var cmd = new SqlCommand(
                $"DELETE FROM {tableName} WHERE [ConversationHandle] = @handle;",
                connection,
                transaction);
            cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private bool NeedsRotation(CachedDialogSlot slot, DateTimeOffset utcNow) =>
        utcNow >= slot.ExpiresAtUtc || slot.MessageCount >= _options.MaxMessagesPerDialog;

    private async Task<CachedDialogSlot> LoadOrCreateOrRotateSlotAsync(
        TopologyModel model,
        DialogSlotKey key,
        CachedDialogSlot? retiringSlot,
        string? contractUri,
        CancellationToken cancellationToken)
    {
        // Autonomous connection + transaction outside any caller SQL transaction (ADR-011 / SPEC-07)
        using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using SqlConnection conn = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var tx = (SqlTransaction)await conn
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.DialogPoolTableName);
        DateTimeOffset now = _timeProvider.GetUtcNow();

        Guid? persistedHandle = null;
        DateTimeOffset persistedCreated = default;
        DateTimeOffset persistedExpires = default;
        long persistedCount = 0;

        await using (var selectCmd = new SqlCommand(
            $"""
             SELECT [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc], [MessageCount]
             FROM {tableName} WITH (UPDLOCK, HOLDLOCK)
             WHERE [InitiatorService] = @initiator
               AND [TargetService] = @target
               AND [SlotIndex] = @slotIndex
               AND [State] = @activeState;
             """,
            conn,
            tx))
        {
            selectCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = key.InitiatorService });
            selectCmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = key.TargetService });
            selectCmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = key.SlotIndex });
            selectCmd.Parameters.Add(new SqlParameter("@activeState", SqlDbType.TinyInt) { Value = ActiveDialogState });

            await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                persistedHandle = reader.GetGuid(0);
                persistedCreated = new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc));
                persistedExpires = new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
                persistedCount = reader.GetInt64(3);
            }
        }

        // Adopt persisted handle if it exists, is not the retiring handle, and is still fresh
        bool isRetiringPersisted = retiringSlot is not null && persistedHandle == retiringSlot.ConversationHandle;
        if (persistedHandle.HasValue
            && !isRetiringPersisted
            && now < persistedExpires
            && persistedCount < _options.MaxMessagesPerDialog)
        {
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            suppress.Complete();

            var adopted = new CachedDialogSlot(persistedHandle.Value, persistedCreated, persistedExpires, persistedCount);
            _slots[key] = adopted;
            return adopted;
        }

        // Create a brand-new independent dialog honoring any per-destination FR-044 routing/encryption options
        EndpointRoutingOptions? route = ResolveRoutingOptions(key.TargetService);
        Guid newHandle = await _transport.BeginDialogAsync(
            conn,
            tx,
            key.InitiatorService,
            key.TargetService,
            contractUri ?? model.MessagingContractUri,
            enableEncryption: route?.EnableDialogEncryption ?? false,
            brokerInstanceSpecifier: route?.RemoteBrokerInstanceGuid?.ToString("D"),
            relatedConversationGroupId: route?.RelatedConversationGroupId,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        DateTimeOffset expiresAt = now.Add(_options.MaxDialogAge);

        await using (var upsertCmd = new SqlCommand(
            $"""
             UPDATE {tableName}
             SET [ConversationHandle] = @handle,
                 [CreatedAtUtc]       = @createdAt,
                 [ExpiresAtUtc]       = @expiresAt,
                 [MessageCount]       = 0,
                 [State]              = @activeState
             WHERE [InitiatorService] = @initiator
               AND [TargetService]    = @target
               AND [SlotIndex]        = @slotIndex;

             IF @@ROWCOUNT = 0
             BEGIN
                 INSERT INTO {tableName}
                     ([InitiatorService], [TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc], [MessageCount], [State])
                 VALUES
                     (@initiator, @target, @slotIndex, @handle, @createdAt, @expiresAt, 0, @activeState);
             END
             """,
            conn,
            tx))
        {
            upsertCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = key.InitiatorService });
            upsertCmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = key.TargetService });
            upsertCmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = key.SlotIndex });
            upsertCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = newHandle });
            upsertCmd.Parameters.Add(new SqlParameter("@createdAt", SqlDbType.DateTime2, 3) { Value = now.UtcDateTime });
            upsertCmd.Parameters.Add(new SqlParameter("@expiresAt", SqlDbType.DateTime2, 3) { Value = expiresAt.UtcDateTime });
            upsertCmd.Parameters.Add(new SqlParameter("@activeState", SqlDbType.TinyInt) { Value = ActiveDialogState });
            await upsertCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        // Gracefully retire old dialog using standard END CONVERSATION (never WITH CLEANUP; ADR-003)
        Guid? handleToRetire = retiringSlot?.ConversationHandle ?? persistedHandle;
        if (handleToRetire.HasValue && handleToRetire.Value != newHandle)
        {
            try
            {
                await _transport.EndConversationAsync(conn, tx, handleToRetire.Value, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                Interlocked.Increment(ref _rotationCount);
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Already closed or errored by target/SQL Server.
            }
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        suppress.Complete();

        var freshSlot = new CachedDialogSlot(newHandle, now, expiresAt, 0);
        _slots[key] = freshSlot;
        return freshSlot;
    }

    private async Task<bool> CheckAndHandleNewBrokerAsync(TopologyModel model, CancellationToken cancellationToken)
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

            using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await using SqlConnection conn = await _connectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);
            await using var tx = (SqlTransaction)await conn
                .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
                .ConfigureAwait(false);

            string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.DialogPoolTableName);
            await using var deleteCmd = new SqlCommand(
                $"DELETE FROM {tableName} WHERE [InitiatorService] = @initiator;",
                conn,
                tx);
            deleteCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = model.BusInitiatorServiceUri });
            await deleteCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            suppress.Complete();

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

    private async Task DeletePersistedSlotIfHandleMatchesAsync(
        string schemaName,
        DialogSlotKey key,
        Guid failedHandle,
        CancellationToken cancellationToken)
    {
        using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using SqlConnection conn = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var tx = (SqlTransaction)await conn
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);
        await using var cmd = new SqlCommand(
            $"""
             DELETE FROM {tableName}
             WHERE [InitiatorService]   = @initiator
               AND [TargetService]      = @target
               AND [SlotIndex]          = @slotIndex
               AND [ConversationHandle] = @handle;
             """,
            conn,
            tx);
        cmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = key.InitiatorService });
        cmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = key.TargetService });
        cmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = key.SlotIndex });
        cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = failedHandle });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        suppress.Complete();
    }

    private async Task<Guid> QueryServiceBrokerGuidAsync(CancellationToken cancellationToken)
    {
        using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using SqlConnection conn = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            "SELECT [service_broker_guid] FROM sys.databases WHERE [database_id] = DB_ID();",
            conn);
        object? result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        suppress.Complete();
        return result is Guid guid ? guid : Guid.Empty;
    }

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

    private readonly record struct DialogSlotKey(string InitiatorService, string TargetService, int SlotIndex);

    /// <summary>
    /// Cached active dialog handle and rotation counters for a single pool slot.
    /// </summary>
    public sealed class CachedDialogSlot(
        Guid conversationHandle,
        DateTimeOffset createdAtUtc,
        DateTimeOffset expiresAtUtc,
        long initialMessageCount)
    {
        private long _messageCount = initialMessageCount;

        /// <summary>Gets the SQL Server Service Broker conversation handle.</summary>
        public Guid ConversationHandle { get; } = conversationHandle;

        /// <summary>Gets the UTC creation timestamp of this dialog.</summary>
        public DateTimeOffset CreatedAtUtc { get; } = createdAtUtc;

        /// <summary>Gets the UTC expiration timestamp after which this dialog rotates gracefully.</summary>
        public DateTimeOffset ExpiresAtUtc { get; } = expiresAtUtc;

        /// <summary>Gets the number of messages sent on this dialog handle so far.</summary>
        public long MessageCount => Volatile.Read(ref _messageCount);

        /// <summary>Atomically increments the sent message count for this slot.</summary>
        public long IncrementMessageCount() => Interlocked.Increment(ref _messageCount);
    }
}
