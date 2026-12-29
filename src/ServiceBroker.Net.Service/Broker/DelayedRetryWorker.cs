using System.Globalization;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Event-driven background worker awaiting native SQL Server <c>http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer</c>
/// wakeups on <c>[sb].[q_retry]</c> via <c>WAITFOR (RECEIVE)</c> (strictly zero table polling; <c>ADR-001</c>, <c>ADR-008</c>, <c>FR-037</c>).
/// </summary>
public sealed partial class DelayedRetryWorker : BackgroundService
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly IDelayedRetryStore _store;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger<DelayedRetryWorker> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly TimerDispatchRetryTracker _retryTracker = new();
    private readonly DeadLetterRouter? _deadLetterRouter;
    private readonly IScheduledMessageStore? _scheduledMessageStore;
    private readonly EndpointRoutingResolver? _routingResolver;
    private long _redeliveredCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="DelayedRetryWorker"/> class.
    /// </summary>
    public DelayedRetryWorker(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        IDelayedRetryStore store,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<DelayedRetryWorker> logger,
        TimeProvider? timeProvider = null,
        DeadLetterRouter? deadLetterRouter = null,
        IScheduledMessageStore? scheduledMessageStore = null,
        EndpointRoutingResolver? routingResolver = null)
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
        _deadLetterRouter = deadLetterRouter;
        _scheduledMessageStore = scheduledMessageStore;
        _routingResolver = routingResolver;
    }

    /// <summary>Gets the cumulative count of delayed messages re-enqueued upon <c>DialogTimer</c> expiration.</summary>
    public long RedeliveredCount => Volatile.Read(ref _redeliveredCount);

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

        await SqlQueueReceiveLoop.RunAsync(
            _transactionFactory,
            _transport,
            _options,
            model.SchemaName,
            model.RetryQueueName,
            _logger,
            _timeProvider,
            static logger => LogWorkerRecovered(logger),
            static (logger, delayMs, ex) => LogWorkerError(logger, delayMs, ex),
            (transaction, batch, postCommitActions, ct) =>
                ProcessRetryBatchAsync(transaction, model.SchemaName, batch, postCommitActions, ct),
            ensureXactAbortOff: true,
            stoppingToken).ConfigureAwait(false);
    }

    private async Task ProcessRetryBatchAsync(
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
                string savepointName = string.Create(CultureInfo.InvariantCulture, $"sb_retry_{timerIndex++}");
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
            await ProcessDialogTimerAsync(transaction, schemaName, timerHandle, postCommitActions, cancellationToken)
                .ConfigureAwait(false);
            postCommitActions.Add(() => _retryTracker.Clear(timerHandle));
            return true;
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

    private async Task ProcessDialogTimerAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid timerHandle,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        DelayedRetryEntry? entry = await _store
            .DeleteAndReturnAsync(transaction, schemaName, timerHandle, cancellationToken)
            .ConfigureAwait(false);

        if (entry is not null)
        {
            try
            {
                await _dispatcher.SendOnTransactionAsync(
                    transaction,
                    entry.TargetService,
                    entry.EnvelopeBody,
                    entry.PartitionKey,
                    cancellationToken).ConfigureAwait(false);
                postCommitActions.Add(() => Interlocked.Increment(ref _redeliveredCount));
            }
            catch (EndpointNotFoundException ex)
            {
                await HandleMissingTargetAsync(transaction, schemaName, timerHandle, entry, ex, postCommitActions, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        await _transport
            .TryEndConversationIgnoringDialogErrorsAsync(transaction, timerHandle, cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task HandleMissingTargetAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid timerHandle,
        DelayedRetryEntry entry,
        EndpointNotFoundException ex,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        string endpointSlug = _topologyStateProvider.TryExtractEndpointName(entry.TargetService, out string? extracted)
            ? extracted
            : ex.EndpointName;

        bool preservedInDlq = false;
        string? validSlug = TryValidateSlug(endpointSlug);
        if (_deadLetterRouter is not null && validSlug is not null)
        {
            string? customDlq = _routingResolver?.Resolve(validSlug)?.DeadLetterEndpoint;
            EndpointTopologyModel fallbackModel = TopologyModel.BuildEndpointModel(
                model.ServicePrefix,
                validSlug,
                enableNativePoisonMessageHandling: false,
                deadLetterEndpoint: customDlq);
            var received = new ReceivedBrokerMessage(
                ConversationGroupId: timerHandle,
                ConversationHandle: timerHandle,
                MessageSequenceNumber: 0,
                MessageTypeName: model.EnvelopeMessageTypeUri,
                MessageBody: entry.EnvelopeBody,
                ServiceName: entry.TargetService,
                ContractName: model.MessagingContractUri,
                QueuingOrder: 0);
            var fault = new FaultMetadata(
                ExceptionType: typeof(EndpointNotFoundException).FullName!,
                Message: ex.Message,
                StackTrace: null,
                RetryAttempts: 0,
                RedeliveryAttempts: 0,
                HostName: Environment.MachineName);

            try
            {
                await _deadLetterRouter.SendToDeadLetterAsync(
                    model,
                    fallbackModel,
                    transaction,
                    received,
                    parsedEnvelope: null,
                    DeadLetterReason.RetryExhausted,
                    fault,
                    cancellationToken).ConfigureAwait(false);
                preservedInDlq = true;
                postCommitActions.Add(() => LogTargetNotFoundPreserved(_logger, timerHandle, endpointSlug, "DLQ"));
            }
            catch (EndpointNotFoundException)
            {
                // Both target endpoint and its DLQ are absent; fall back to [sb].[ScheduledMessages] Failed row.
            }
        }

        if (!preservedInDlq)
        {
            if (_scheduledMessageStore is null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw();
            }

            Guid tokenId = Guid.CreateVersion7();
            DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
            var failedEntry = new ScheduledMessageEntry(
                TokenId: tokenId,
                OperationKind: ScheduledMessageOperationKind.Send,
                TargetEndpoint: endpointSlug,
                PartitionKey: entry.PartitionKey,
                MessageTypes: [],
                EnvelopeJsonUtf8: entry.EnvelopeBody,
                ScheduledEnqueueTimeUtc: nowUtc,
                ConversationHandle: timerHandle,
                CreatedAtUtc: nowUtc);

            await _scheduledMessageStore
                .MarkFailedAsync(transaction, schemaName, failedEntry, nowUtc.UtcDateTime, cancellationToken)
                .ConfigureAwait(false);

            postCommitActions.Add(() => LogTargetNotFoundPreserved(_logger, timerHandle, endpointSlug, $"ScheduledMessages(Failed, TokenId={tokenId})"));
        }
    }

    private static string? TryValidateSlug(string endpointSlug)
    {
        try
        {
            return SqlIdentifierValidator.ValidateEndpointName(endpointSlug);
        }
        catch (ServiceBrokerConfigurationException)
        {
            return null;
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DelayedRetryWorkerTransientOutage,
        Level = LogLevel.Warning,
        Message = "DelayedRetryWorker encountered a transient SQL outage; retrying in {DelayMs} ms.")]
    private static partial void LogWorkerError(ILogger logger, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DelayedRetryWorkerConnectivityRecovered,
        Level = LogLevel.Information,
        Message = "DelayedRetryWorker recovered SQL connectivity cleanly.")]
    private static partial void LogWorkerRecovered(ILogger logger);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DelayedRetryDispatchDeferred,
        EventName = "DelayedRetryDispatchDeferred",
        Level = LogLevel.Warning,
        Message = "Delayed retry dispatch for dialog '{ConversationHandle}' failed transiently (attempt {AttemptNumber}); rolled back to savepoint and re-armed timer for {RetryDelaySeconds} s to avoid poisoning q_retry.")]
    private static partial void LogDispatchDeferred(
        ILogger logger,
        Guid conversationHandle,
        int attemptNumber,
        int retryDelaySeconds,
        Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DelayedRetryTargetEndpointNotFound,
        EventName = "DelayedRetryTargetEndpointNotFound",
        Level = LogLevel.Error,
        Message = "Delayed retry dialog '{ConversationHandle}' target endpoint '{EndpointName}' no longer exists (or is not accessible to the SQL login); message preserved in {Destination} to avoid losing the message or retrying endlessly.")]
    private static partial void LogTargetNotFoundPreserved(
        ILogger logger,
        Guid conversationHandle,
        string endpointName,
        string destination);
}
