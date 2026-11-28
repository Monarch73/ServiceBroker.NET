using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Background worker draining <c>EndDialog</c> and <c>Error</c> system messages on the broker's initiator bus queue
/// (<c>[sb].[q_{broker}_bus]</c>) so pooled dialogs close cleanly with zero endpoint leaks (<c>ADR-003</c>, <c>FR-012</c>).
/// </summary>
public sealed partial class InitiatorBusCleanerWorker : BackgroundService
{
    private readonly BrokerEngine _engine;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger<InitiatorBusCleanerWorker> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="InitiatorBusCleanerWorker"/> class.
    /// </summary>
    public InitiatorBusCleanerWorker(
        BrokerEngine engine,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<InitiatorBusCleanerWorker> logger)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(logger);

        _engine = engine;
        _systemHandler = systemHandler;
        _logger = logger;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _engine.InitializeAsync(stoppingToken).ConfigureAwait(false);
        TopologyModel model = _engine.CurrentModel;
        int waitTimeoutMs = Math.Clamp((int)_engine.Options.ReceiveWaitTimeout.TotalMilliseconds, 500, 10_000);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using SqlConnection connection = await _engine.ConnectionFactory
                    .CreateOpenConnectionAsync(stoppingToken)
                    .ConfigureAwait(false);

                while (!stoppingToken.IsCancellationRequested)
                {
                    await using var transaction = (SqlTransaction)await connection
                        .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, stoppingToken)
                        .ConfigureAwait(false);

                    IReadOnlyList<ReceivedBrokerMessage> batch = await _engine.Transport.ReceiveBatchAsync(
                        connection,
                        transaction,
                        model.SchemaName,
                        model.BusInitiatorQueueName,
                        batchSize: 10,
                        waitTimeoutMs: waitTimeoutMs,
                        cancellationToken: stoppingToken).ConfigureAwait(false);

                    foreach (ReceivedBrokerMessage message in batch)
                    {
                        await _systemHandler.TryHandleAsync(
                            connection,
                            transaction,
                            message,
                            onEndDialog: (handle, _) =>
                            {
                                _engine.InvalidateDialogHandle(handle);
                                return Task.CompletedTask;
                            },
                            onDialogError: (handle, _, _) =>
                            {
                                _engine.InvalidateDialogHandle(handle);
                                return Task.CompletedTask;
                            },
                            cancellationToken: stoppingToken).ConfigureAwait(false);
                    }

                    await transaction.CommitAsync(stoppingToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (SqlException ex) when (stoppingToken.IsCancellationRequested)
            {
                _ = ex;
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                LogCleanerError(_logger, ex);
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Warning,
        Message = "Initiator bus cleaner loop encountered a transient error; retrying shortly.")]
    private static partial void LogCleanerError(ILogger logger, Exception exception);
}
