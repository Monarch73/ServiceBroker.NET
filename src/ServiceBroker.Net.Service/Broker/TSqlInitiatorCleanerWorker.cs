using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Background worker draining <c>EndDialog</c> and <c>Error</c> system messages on the T-SQL native bridge
/// initiator queue (<c>[sb].[q_tsql_initiator]</c>) and asynchronously rotating expired
/// <c>[sb].[TSqlDialogPool]</c> entries using a deadlock-free two-transaction handoff.
/// </summary>
public sealed partial class TSqlInitiatorCleanerWorker : BackgroundService
{
    private const int MaxRotationBatchSize = 32;
    private static readonly TimeSpan MaxRotationInterval = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan OldDialogCloseTimeout = TimeSpan.FromSeconds(5);

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ITSqlDialogPoolStore _store;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger<TSqlInitiatorCleanerWorker> _logger;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="TSqlInitiatorCleanerWorker"/> class.
    /// </summary>
    public TSqlInitiatorCleanerWorker(
        ITopologyStateProvider topologyStateProvider,
        ITSqlDialogPoolStore store,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<TSqlInitiatorCleanerWorker> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(logger);

        _topologyStateProvider = topologyStateProvider;
        _store = store;
        _transactionFactory = transactionFactory;
        _transport = transport;
        _options = options.Value;
        _systemHandler = systemHandler;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        ITopologyModel? model = await SqlQueueReceiveLoop
            .TryInitializeTopologyAsync(
                _topologyStateProvider,
                _options,
                _logger,
                _timeProvider,
                stoppingToken)
            .ConfigureAwait(false);
        if (model is null)
        {
            return;
        }

        Task receiveTask = SqlQueueReceiveLoop.RunAsync(
            _transactionFactory,
            _transport,
            _options,
            model.SchemaName,
            model.TSqlInitiatorQueueName,
            _logger,
            _timeProvider,
            static logger => LogCleanerRecovered(logger),
            static (logger, delayMs, ex) => LogCleanerError(logger, delayMs, ex),
            (transaction, batch, postCommitActions, ct) =>
                ProcessCleanerBatchAsync(model.SchemaName, transaction, batch, postCommitActions, ct),
            stoppingToken);

        Task rotationTask = RunRotationLoopAsync(model, stoppingToken);

        await Task.WhenAll(receiveTask, rotationTask).ConfigureAwait(false);
    }

    internal static TimeSpan ComputeRotationInterval(TimeSpan maxDialogAge)
    {
        TimeSpan halfAge = TimeSpan.FromTicks(Math.Max(0, maxDialogAge.Ticks / 2));
        if (halfAge <= TimeSpan.Zero)
        {
            return MaxRotationInterval;
        }

        return halfAge < MaxRotationInterval ? halfAge : MaxRotationInterval;
    }

    internal async Task ProcessCleanerBatchAsync(
        string schemaName,
        IBrokerTransactionContext transaction,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(batch);
        ArgumentNullException.ThrowIfNull(postCommitActions);

        foreach (ReceivedBrokerMessage message in batch)
        {
            await _systemHandler.TryHandleAsync(
                transaction,
                message,
                onEndDialog: async (handle, ct) =>
                {
                    await _store
                        .DeleteByConversationHandleAsync(transaction, schemaName, handle, ct)
                        .ConfigureAwait(false);
                    postCommitActions.Add(static () => ServiceBrokerMetrics.RecordTSqlDialogCleaned());
                },
                onDialogError: async (handle, _, ct) =>
                {
                    await _store
                        .DeleteByConversationHandleAsync(transaction, schemaName, handle, ct)
                        .ConfigureAwait(false);
                    postCommitActions.Add(static () => ServiceBrokerMetrics.RecordTSqlDialogCleaned());
                },
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
    }

    internal async Task<int> RotateExpiredDialogsAsync(
        ITopologyModel model,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);

        DateTime utcNow = _timeProvider.GetUtcNow().UtcDateTime;
        IReadOnlyList<TSqlExpiredDialogSlot> expiredSlots = await _store
            .ListExpiredSlotsAsync(model.SchemaName, utcNow, MaxRotationBatchSize, cancellationToken)
            .ConfigureAwait(false);

        int rotatedCount = 0;
        foreach (TSqlExpiredDialogSlot slot in expiredSlots)
        {
            cancellationToken.ThrowIfCancellationRequested();

            bool rotated = await RotateSingleSlotAsync(model, slot, cancellationToken)
                .ConfigureAwait(false);
            if (rotated)
            {
                rotatedCount++;
            }
        }

        return rotatedCount;
    }

    private async Task RunRotationLoopAsync(ITopologyModel model, CancellationToken stoppingToken)
    {
        TimeSpan interval = ComputeRotationInterval(_options.MaxDialogAge);
        using var timer = new PeriodicTimer(interval, _timeProvider);

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                try
                {
                    await RotateExpiredDialogsAsync(model, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    LogCleanerError(_logger, (int)interval.TotalMilliseconds, ex);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
    }

    private async Task<bool> RotateSingleSlotAsync(
        ITopologyModel model,
        TSqlExpiredDialogSlot slot,
        CancellationToken cancellationToken)
    {
        // Tx 1 (Autonomous): open a fresh dialog and conditionally swap [sb].[TSqlDialogPool].
        Guid? replacedOldHandle = await _transactionFactory.ExecuteAutonomousAsync<Guid?>(
            async (tx, ct) =>
            {
                Guid newHandle;
                try
                {
                    newHandle = await _transport.BeginDialogAsync(
                        tx,
                        model.TSqlInitiatorServiceUri,
                        slot.TargetService,
                        model.MessagingContractUri,
                        enableEncryption: false,
                        brokerInstanceSpecifier: SqlServiceBrokerTransport.CurrentDatabaseBrokerInstance,
                        cancellationToken: ct).ConfigureAwait(false);
                }
                catch (EndpointNotFoundException)
                {
                    await _store
                        .DeleteByConversationHandleAsync(tx, model.SchemaName, slot.ConversationHandle, ct)
                        .ConfigureAwait(false);
                    await _transport
                        .TryEndConversationIgnoringDialogErrorsAsync(tx, slot.ConversationHandle, ct)
                        .ConfigureAwait(false);
                    return null;
                }

                DateTimeOffset now = _timeProvider.GetUtcNow();
                DateTime createdAtUtc = now.UtcDateTime;
                DateTime expiresAtUtc = now.Add(_options.MaxDialogAge).UtcDateTime;

                Guid? oldHandle = await _store.ReplaceExpiredSlotAsync(
                    tx,
                    model.SchemaName,
                    slot.TargetService,
                    slot.SlotIndex,
                    slot.ConversationHandle,
                    newHandle,
                    createdAtUtc,
                    expiresAtUtc,
                    ct).ConfigureAwait(false);

                if (oldHandle is null)
                {
                    await _transport
                        .TryEndConversationIgnoringDialogErrorsAsync(tx, newHandle, ct)
                        .ConfigureAwait(false);
                    return null;
                }

                return oldHandle;
            },
            cancellationToken).ConfigureAwait(false);

        if (!replacedOldHandle.HasValue)
        {
            return false;
        }

        // Tx 2 (Autonomous, post-commit): close old handle with a bounded timeout unlinked from caller cancellation.
        try
        {
            using var closeCts = new CancellationTokenSource(OldDialogCloseTimeout, _timeProvider);
            await _transactionFactory.ExecuteAutonomousAsync(
                (tx, ct) => _transport.TryEndConversationIgnoringDialogErrorsAsync(
                    tx,
                    replacedOldHandle.Value,
                    ct),
                closeCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogOldHandleCloseFailed(_logger, slot.TargetService, slot.SlotIndex, replacedOldHandle.Value, ex);
        }

        ServiceBrokerMetrics.RecordTSqlDialogRotated();
        LogDialogPoolRotated(_logger, slot.TargetService, slot.SlotIndex, replacedOldHandle.Value);
        return true;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TSqlInitiatorCleanerTransientOutage,
        Level = LogLevel.Warning,
        Message = "T-SQL initiator cleaner loop encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogCleanerError(ILogger logger, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TSqlInitiatorCleanerConnectivityRecovered,
        Level = LogLevel.Information,
        Message = "T-SQL initiator cleaner loop recovered SQL connectivity cleanly.")]
    private static partial void LogCleanerRecovered(ILogger logger);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TSqlDialogPoolRotated,
        Level = LogLevel.Information,
        Message = "Rotated expired T-SQL dialog pool slot for target '{TargetService}' (SlotIndex={SlotIndex}, OldHandle={OldHandle}).")]
    private static partial void LogDialogPoolRotated(ILogger logger, string targetService, int slotIndex, Guid oldHandle);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TSqlDialogOldHandleCloseFailed,
        Level = LogLevel.Warning,
        Message = "Failed to close superseded T-SQL dialog handle post-swap for target '{TargetService}' (SlotIndex={SlotIndex}, OldHandle={OldHandle}); the slot was already rotated.")]
    private static partial void LogOldHandleCloseFailed(
        ILogger logger,
        string targetService,
        int slotIndex,
        Guid oldHandle,
        Exception exception);
}
