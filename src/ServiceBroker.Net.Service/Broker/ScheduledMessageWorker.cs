using System.Globalization;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Event-driven background worker awaiting native SQL Server <c>DialogTimer</c> wakeups on
/// <c>[sb].[q_scheduler]</c> via <c>WAITFOR (RECEIVE)</c> (strictly zero table polling, zero <c>WITH CLEANUP</c>).
/// </summary>
public sealed partial class ScheduledMessageWorker : BackgroundService
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly IScheduledMessageStore _store;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger<ScheduledMessageWorker> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly IRecurringScheduleService? _recurringScheduleService;
    private readonly TimerDispatchRetryTracker _retryTracker = new();
    private long _dispatchedCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="ScheduledMessageWorker"/> class.
    /// </summary>
    public ScheduledMessageWorker(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        IScheduledMessageStore store,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<ScheduledMessageWorker> logger,
        TimeProvider? timeProvider = null,
        IRecurringScheduleService? recurringScheduleService = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(logger);

        _topologyStateProvider = topologyStateProvider;
        _dispatcher = dispatcher;
        _store = store;
        _transactionFactory = transactionFactory;
        _transport = transport;
        _options = options.Value;
        _systemHandler = systemHandler;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _recurringScheduleService = recurringScheduleService;
    }

    /// <summary>Gets the cumulative count of scheduled messages dispatched upon <c>DialogTimer</c> expiration.</summary>
    public long DispatchedCount => Volatile.Read(ref _dispatchedCount);

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        ITopologyModel? model = await SqlQueueReceiveLoop
            .TryInitializeTopologyAsync(
                _topologyStateProvider,
                _options,
                _logger,
                _timeProvider,
                static (logger, delayMs, ex) => LogWorkerError(logger, delayMs, ex),
                stoppingToken)
            .ConfigureAwait(false);
        if (model is null)
        {
            return;
        }

        if (_recurringScheduleService is not null)
        {
            try
            {
                await _recurringScheduleService.ReconcileOrphanedTimersAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                LogWorkerError(_logger, 0, ex);
            }
        }

        await SqlQueueReceiveLoop.RunAsync(
            _transactionFactory,
            _transport,
            _options,
            model.SchemaName,
            model.SchedulerQueueName,
            _logger,
            _timeProvider,
            static logger => LogWorkerRecovered(logger),
            static (logger, delayMs, ex) => LogWorkerError(logger, delayMs, ex),
            (transaction, batch, postCommitActions, ct) =>
                ProcessBatchAsync(transaction, model.SchemaName, batch, postCommitActions, ct),
            ensureXactAbortOff: true,
            stoppingToken).ConfigureAwait(false);
    }

    private async Task ProcessBatchAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        var endedHandles = new HashSet<Guid>();
        int timerIndex = 0;
        foreach (ReceivedBrokerMessage message in batch)
        {
            if (endedHandles.Contains(message.ConversationHandle))
            {
                continue;
            }

            if (string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.DialogTimer, StringComparison.Ordinal))
            {
                string savepointName = string.Create(CultureInfo.InvariantCulture, $"sb_sched_{timerIndex++}");
                bool dialogEnded = await ProcessDialogTimerWithSavepointAsync(
                    transaction,
                    schemaName,
                    message.ConversationHandle,
                    savepointName,
                    postCommitActions,
                    cancellationToken).ConfigureAwait(false);
                if (dialogEnded)
                {
                    endedHandles.Add(message.ConversationHandle);
                }

                continue;
            }

            if (await _systemHandler.TryHandleAsync(
                    transaction,
                    message,
                    cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                endedHandles.Add(message.ConversationHandle);
            }
        }
    }

    private async Task<bool> ProcessDialogTimerWithSavepointAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid timerHandle,
        string savepointName,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        await transaction.SavepointAsync(savepointName, cancellationToken).ConfigureAwait(false);
        int postCommitStartCount = postCommitActions.Count;

        try
        {
            bool dialogEnded = await ProcessDialogTimerAsync(
                transaction,
                schemaName,
                timerHandle,
                postCommitActions,
                cancellationToken).ConfigureAwait(false);
            postCommitActions.Add(() => _retryTracker.Clear(timerHandle));
            return dialogEnded;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (postCommitActions.Count > postCommitStartCount)
            {
                postCommitActions.RemoveRange(postCommitStartCount, postCommitActions.Count - postCommitStartCount);
            }

            if (!await transaction.TryRollbackToSavepointAsync(savepointName, cancellationToken).ConfigureAwait(false))
            {
                throw;
            }

            (int attemptNumber, int retryDelaySeconds) = _retryTracker.PeekNextRetry(
                timerHandle,
                _options.SqlReconnectMinDelay,
                _options.SqlReconnectMaxDelay,
                SqlTransientErrorDetector.IsDeadlock(ex));
            await _transport
                .BeginConversationTimerAsync(transaction, timerHandle, retryDelaySeconds, cancellationToken)
                .ConfigureAwait(false);

            DateTimeOffset nowUtc = _timeProvider.GetUtcNow();
            postCommitActions.Add(() =>
            {
                _retryTracker.RecordFailure(timerHandle, attemptNumber, nowUtc);
                LogDispatchDeferred(_logger, timerHandle, attemptNumber, retryDelaySeconds, ex);
            });

            return false;
        }
    }

    private async Task<bool> ProcessDialogTimerAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid timerHandle,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        ScheduledMessageEntry? entry = await _store
            .ClaimForDispatchAsync(
                transaction,
                schemaName,
                timerHandle,
                _options.DeleteCompletedScheduledMessages,
                _timeProvider.GetUtcNow().UtcDateTime,
                cancellationToken)
            .ConfigureAwait(false);

        if (entry is not null)
        {
            string metricTarget = entry.OperationKind == ScheduledMessageOperationKind.Send
                ? !string.IsNullOrWhiteSpace(entry.TargetEndpoint)
                    ? entry.TargetEndpoint
                    : ServiceBrokerServiceDefaults.UnknownMessageType
                : entry.MessageTypes.Count > 0
                    ? entry.MessageTypes[0]
                    : ServiceBrokerServiceDefaults.UnknownMessageType;

            try
            {
                if (entry.OperationKind == ScheduledMessageOperationKind.Send)
                {
                    if (string.IsNullOrWhiteSpace(entry.TargetEndpoint))
                    {
                        throw new ServiceBrokerConfigurationException(
                            $"Persisted scheduled Send message '{entry.TokenId}' is missing a target endpoint.");
                    }

                    string targetServiceUri = _topologyStateProvider.ResolveTargetServiceUri(entry.TargetEndpoint);
                    await _dispatcher.SendOnTransactionAsync(
                        transaction,
                        targetServiceUri,
                        entry.EnvelopeJsonUtf8,
                        entry.PartitionKey,
                        cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await _dispatcher.PublishOnTransactionAsync(
                        transaction,
                        entry.MessageTypes,
                        entry.EnvelopeJsonUtf8,
                        entry.PartitionKey,
                        cancellationToken: cancellationToken).ConfigureAwait(false);
                }

                postCommitActions.Add(() =>
                {
                    Interlocked.Increment(ref _dispatchedCount);
                    ServiceBrokerMetrics.RecordScheduledMessageDispatched(metricTarget);
                });
            }
            catch (Exception ex) when (ScheduledDispatchFailureClassifier.IsPermanentDispatchException(ex))
            {
                await _store
                    .MarkFailedAsync(
                        transaction,
                        schemaName,
                        entry,
                        _timeProvider.GetUtcNow().UtcDateTime,
                        cancellationToken)
                    .ConfigureAwait(false);

                postCommitActions.Add(() => LogDispatchFailed(_logger, entry.TokenId, entry.OperationKind, metricTarget, ex));
            }
        }
        else if (_recurringScheduleService is not null)
        {
            bool rearmed = await _recurringScheduleService
                .ProcessDialogTimerAsync(transaction, schemaName, timerHandle, postCommitActions, cancellationToken)
                .ConfigureAwait(false);
            if (rearmed)
            {
                return false;
            }
        }

        await _transport
            .TryEndConversationIgnoringDialogErrorsAsync(transaction, timerHandle, cancellationToken)
            .ConfigureAwait(false);
        return true;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ScheduledMessageWorkerTransientOutage,
        Level = LogLevel.Warning,
        Message = "ScheduledMessageWorker encountered a transient SQL outage; retrying in {DelayMs} ms.")]
    private static partial void LogWorkerError(ILogger logger, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ScheduledMessageWorkerConnectivityRecovered,
        Level = LogLevel.Information,
        Message = "ScheduledMessageWorker recovered SQL connectivity cleanly.")]
    private static partial void LogWorkerRecovered(ILogger logger);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ScheduledMessageDispatchFailed,
        EventName = "ScheduledMessageDispatchFailed",
        Level = LogLevel.Error,
        Message = "Scheduled message '{TokenId}' (OperationKind={OperationKind}, Target='{Target}') failed permanently and was set aside to avoid poisoning q_scheduler.")]
    private static partial void LogDispatchFailed(
        ILogger logger,
        Guid tokenId,
        ScheduledMessageOperationKind operationKind,
        string target,
        Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ScheduledMessageDispatchDeferred,
        EventName = "ScheduledMessageDispatchDeferred",
        Level = LogLevel.Warning,
        Message = "Scheduled timer dispatch for dialog '{ConversationHandle}' failed transiently (attempt {AttemptNumber}); rolled back to savepoint and re-armed timer for {RetryDelaySeconds} s to avoid poisoning q_scheduler.")]
    private static partial void LogDispatchDeferred(
        ILogger logger,
        Guid conversationHandle,
        int attemptNumber,
        int retryDelaySeconds,
        Exception exception);
}
