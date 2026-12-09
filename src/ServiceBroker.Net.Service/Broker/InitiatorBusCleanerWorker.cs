using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Background worker draining <c>EndDialog</c> and <c>Error</c> system messages on the broker's initiator bus queue
/// (<c>[sb].[q_{broker}_bus]</c>) so pooled dialogs close cleanly with zero endpoint leaks (<c>ADR-003</c>, <c>FR-012</c>, <c>FR-013</c>, <c>FR-024</c>).
/// </summary>
public sealed partial class InitiatorBusCleanerWorker : BackgroundService
{
    private readonly BrokerEngine _engine;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger<InitiatorBusCleanerWorker> _logger;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="InitiatorBusCleanerWorker"/> class.
    /// </summary>
    public InitiatorBusCleanerWorker(
        BrokerEngine engine,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<InitiatorBusCleanerWorker> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(logger);

        _engine = engine;
        _systemHandler = systemHandler;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            await _engine.InitializeAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return;
        }
        catch (SqlException) when (stoppingToken.IsCancellationRequested)
        {
            return;
        }

        TopologyModel model = _engine.CurrentModel;

        await SqlQueueReceiveLoop.RunAsync(
            _engine,
            model.SchemaName,
            model.BusInitiatorQueueName,
            _logger,
            _timeProvider,
            static logger => LogCleanerRecovered(logger),
            static (logger, delayMs, ex) => LogCleanerError(logger, delayMs, ex),
            ProcessBusCleanerBatchAsync,
            stoppingToken).ConfigureAwait(false);
    }

    private async Task ProcessBusCleanerBatchAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        foreach (ReceivedBrokerMessage message in batch)
        {
            await _systemHandler.TryHandleAsync(
                connection,
                transaction,
                message,
                onEndDialog: (handle, ct) =>
                    _engine.InvalidateDialogHandleAsync(handle, connection, transaction, ct),
                onDialogError: (handle, _, ct) =>
                    _engine.InvalidateDialogHandleAsync(handle, connection, transaction, ct),
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.InitiatorBusCleanerTransientOutage,
        Level = LogLevel.Warning,
        Message = "Initiator bus cleaner loop encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogCleanerError(ILogger logger, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.InitiatorBusCleanerConnectivityRecovered,
        Level = LogLevel.Information,
        Message = "Initiator bus cleaner loop recovered SQL connectivity cleanly.")]
    private static partial void LogCleanerRecovered(ILogger logger);
}
