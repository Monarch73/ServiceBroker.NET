using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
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
        TimeProvider? timeProvider = null)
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
    }

    /// <summary>Gets the cumulative count of delayed messages re-enqueued upon <c>DialogTimer</c> expiration.</summary>
    public long RedeliveredCount => Volatile.Read(ref _redeliveredCount);

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            await _topologyStateProvider.InitializeAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex) when (stoppingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))
        {
            return;
        }

        TopologyModel model = _topologyStateProvider.CurrentModel;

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
            (transaction, batch, _, ct) =>
                ProcessRetryBatchAsync(transaction, model.SchemaName, batch, ct),
            stoppingToken).ConfigureAwait(false);
    }

    private async Task ProcessRetryBatchAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        CancellationToken cancellationToken)
    {
        var endedHandles = new HashSet<Guid>();
        foreach (ReceivedBrokerMessage message in batch)
        {
            if (endedHandles.Contains(message.ConversationHandle))
            {
                continue;
            }

            if (string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.DialogTimer, StringComparison.Ordinal))
            {
                await ProcessDialogTimerAsync(transaction, schemaName, message.ConversationHandle, cancellationToken)
                    .ConfigureAwait(false);
                endedHandles.Add(message.ConversationHandle);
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

    private async Task ProcessDialogTimerAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid timerHandle,
        CancellationToken cancellationToken)
    {
        DelayedRetryEntry? entry = await _store
            .DeleteAndReturnAsync(transaction, schemaName, timerHandle, cancellationToken)
            .ConfigureAwait(false);

        if (entry is not null)
        {
            await _dispatcher.SendOnTransactionAsync(
                transaction,
                entry.TargetService,
                entry.EnvelopeBody,
                entry.PartitionKey,
                cancellationToken).ConfigureAwait(false);
            Interlocked.Increment(ref _redeliveredCount);
        }

        try
        {
            await _transport.EndConversationAsync(transaction, timerHandle, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            // Already ended.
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
}
