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
        int waitTimeoutMs = Math.Clamp((int)_engine.Options.ReceiveWaitTimeout.TotalMilliseconds, 500, 10_000);
        int outageAttempt = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            SqlConnection? connection = null;
            try
            {
                connection = await _engine.ConnectionFactory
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

                    if (outageAttempt > 0)
                    {
                        outageAttempt = 0;
                        LogCleanerRecovered(_logger);
                    }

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
                            cancellationToken: stoppingToken).ConfigureAwait(false);
                    }

                    await transaction.CommitAsync(stoppingToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (SqlException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                bool isDeadlock = ex is SqlException sqlEx && SqlTransientErrorDetector.IsDeadlock(sqlEx);
                if (connection is not null && SqlTransientErrorDetector.ShouldClearConnectionPool(ex))
                {
                    try
                    {
                        SqlConnection.ClearPool(connection);
                    }
                    catch (InvalidOperationException)
                    {
                        // Best-effort pool clear.
                    }
                }

                TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                    outageAttempt,
                    _engine.Options.SqlReconnectMinDelay,
                    _engine.Options.SqlReconnectMaxDelay,
                    isDeadlock);
                outageAttempt++;

                LogCleanerError(_logger, (int)delay.TotalMilliseconds, ex);
                try
                {
                    await Task.Delay(delay, _timeProvider, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
            finally
            {
                if (connection is not null)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }

    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Warning,
        Message = "Initiator bus cleaner loop encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogCleanerError(ILogger logger, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = 4002,
        Level = LogLevel.Information,
        Message = "Initiator bus cleaner loop recovered SQL connectivity cleanly.")]
    private static partial void LogCleanerRecovered(ILogger logger);
}
