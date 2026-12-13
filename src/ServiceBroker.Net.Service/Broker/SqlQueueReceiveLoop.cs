using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Shared SQL Server <c>WAITFOR (RECEIVE)</c> loop with transient connection recovery, exponential backoff,
/// and strictly post-commit callback execution for system background workers.
/// </summary>
internal static class SqlQueueReceiveLoop
{
    public static Task RunAsync(
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        SqlServerTransportOptions options,
        string schemaName,
        string queueName,
        ILogger logger,
        TimeProvider timeProvider,
        Action<ILogger> logRecovered,
        Action<ILogger, int, Exception> logError,
        Func<IBrokerTransactionContext, IReadOnlyList<ReceivedBrokerMessage>, List<Action>, CancellationToken, Task> processBatchAsync,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logRecovered);
        ArgumentNullException.ThrowIfNull(logError);
        ArgumentNullException.ThrowIfNull(processBatchAsync);

        int waitTimeoutMs = Math.Clamp(
            (int)options.ReceiveWaitTimeout.TotalMilliseconds,
            ServiceBrokerServiceDefaults.MinReceiveWaitTimeoutMs,
            ServiceBrokerServiceDefaults.MaxReceiveWaitTimeoutMs);
        int batchSize = options.SystemWorkerReceiveBatchSize;

        return RunCoreAsync(
            openConnectionAsync: ct => transactionFactory.OpenSessionAsync(ensureXactAbortOff: false, ct).AsTask(),
            beginTransactionAsync: static (session, ct) => session.BeginTransactionAsync(ct).AsTask(),
            receiveBatchAsync: (_, tx, ct) => transport.ReceiveBatchAsync(
                tx,
                schemaName,
                queueName,
                batchSize: batchSize,
                waitTimeoutMs: waitTimeoutMs,
                cancellationToken: ct),
            processBatchAsync: (_, tx, batch, postCommitActions, ct) =>
                processBatchAsync(tx, batch, postCommitActions, ct),
            commitTransactionAsync: static (tx, ct) => tx.CommitAsync(ct),
            clearPool: static (session, ex) => session.ClearPoolOnTransientError(ex),
            reconnectMinDelay: options.SqlReconnectMinDelay,
            reconnectMaxDelay: options.SqlReconnectMaxDelay,
            logger: logger,
            timeProvider: timeProvider,
            logRecovered: logRecovered,
            logError: logError,
            stoppingToken: stoppingToken);
    }

    internal static async Task RunCoreAsync<TConnection, TTransaction>(
        Func<CancellationToken, Task<TConnection>> openConnectionAsync,
        Func<TConnection, CancellationToken, Task<TTransaction>> beginTransactionAsync,
        Func<TConnection, TTransaction, CancellationToken, Task<IReadOnlyList<ReceivedBrokerMessage>>> receiveBatchAsync,
        Func<TConnection, TTransaction, IReadOnlyList<ReceivedBrokerMessage>, List<Action>, CancellationToken, Task> processBatchAsync,
        Func<TTransaction, CancellationToken, Task> commitTransactionAsync,
        Action<TConnection, Exception>? clearPool,
        TimeSpan reconnectMinDelay,
        TimeSpan reconnectMaxDelay,
        ILogger logger,
        TimeProvider timeProvider,
        Action<ILogger> logRecovered,
        Action<ILogger, int, Exception> logError,
        CancellationToken stoppingToken)
        where TConnection : class, IAsyncDisposable
        where TTransaction : class, IAsyncDisposable
    {
        int outageAttempt = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            TConnection? connection = null;
            try
            {
                connection = await openConnectionAsync(stoppingToken).ConfigureAwait(false);

                while (!stoppingToken.IsCancellationRequested)
                {
                    await using TTransaction transaction = await beginTransactionAsync(connection, stoppingToken)
                        .ConfigureAwait(false);

                    IReadOnlyList<ReceivedBrokerMessage> batch = await receiveBatchAsync(
                        connection,
                        transaction,
                        stoppingToken).ConfigureAwait(false);

                    if (outageAttempt > 0)
                    {
                        outageAttempt = 0;
                        logRecovered(logger);
                    }

                    var postCommitActions = new List<Action>();
                    await processBatchAsync(
                        connection,
                        transaction,
                        batch,
                        postCommitActions,
                        stoppingToken).ConfigureAwait(false);

                    await commitTransactionAsync(transaction, stoppingToken).ConfigureAwait(false);

                    // Execute post-commit callbacks strictly after SQL transaction commit succeeds.
                    foreach (Action complete in postCommitActions)
                    {
                        complete();
                    }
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
                if (connection is not null && clearPool is not null)
                {
                    clearPool(connection, ex);
                }

                TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                    outageAttempt,
                    reconnectMinDelay,
                    reconnectMaxDelay,
                    isDeadlock);
                outageAttempt++;

                logError(logger, (int)delay.TotalMilliseconds, ex);
                try
                {
                    await Task.Delay(delay, timeProvider, stoppingToken).ConfigureAwait(false);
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
}
