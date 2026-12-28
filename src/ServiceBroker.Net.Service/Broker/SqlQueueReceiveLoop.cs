using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Shared SQL Server <c>WAITFOR (RECEIVE)</c> loop with transient connection recovery, exponential backoff,
/// and strictly post-commit callback execution for system background workers.
/// </summary>
internal static class SqlQueueReceiveLoop
{
    public static Task<ITopologyModel?> TryInitializeTopologyAsync(
        ITopologyStateProvider topologyStateProvider,
        CancellationToken stoppingToken) =>
        TryInitializeTopologyAsync(
            topologyStateProvider,
            new SqlServerTransportOptions(),
            NullLogger.Instance,
            TimeProvider.System,
            static (_, _, _) => { },
            stoppingToken);

    public static async Task<ITopologyModel?> TryInitializeTopologyAsync(
        ITopologyStateProvider topologyStateProvider,
        SqlServerTransportOptions options,
        ILogger logger,
        TimeProvider timeProvider,
        Action<ILogger, int, Exception> logError,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logError);

        int attempt = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await topologyStateProvider.InitializeAsync(stoppingToken).ConfigureAwait(false);
                return topologyStateProvider.CurrentModel;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return null;
            }
            catch (Exception ex) when (stoppingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))
            {
                return null;
            }
            catch (Exception ex) when (IsTransientStartupConnectionFailure(ex))
            {
                TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                    attempt++,
                    options.SqlReconnectMinDelay,
                    options.SqlReconnectMaxDelay,
                    SqlTransientErrorDetector.IsDeadlock(ex));
                logError(logger, (int)delay.TotalMilliseconds, ex);
                try
                {
                    await Task.Delay(delay, timeProvider, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return null;
                }
            }
        }

        return null;
    }

    private static bool IsTransientStartupConnectionFailure(Exception ex) =>
        ex is InvalidOperationException || SqlTransientErrorDetector.IsTransient(ex);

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
        CancellationToken stoppingToken) =>
        RunAsync(
            transactionFactory,
            transport,
            options,
            schemaName,
            queueName,
            logger,
            timeProvider,
            logRecovered,
            logError,
            processBatchAsync,
            ensureXactAbortOff: false,
            stoppingToken);

    public static async Task RunAsync(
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
        bool ensureXactAbortOff,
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
        int outageAttempt = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            IBrokerConnectionSession? session = null;
            try
            {
                session = await transactionFactory
                    .OpenSessionAsync(ensureXactAbortOff: ensureXactAbortOff, stoppingToken)
                    .ConfigureAwait(false);

                while (!stoppingToken.IsCancellationRequested)
                {
                    await using IBrokerTransactionContext transaction = await session
                        .BeginTransactionAsync(stoppingToken)
                        .ConfigureAwait(false);

                    IReadOnlyList<ReceivedBrokerMessage> batch = await transport.ReceiveBatchAsync(
                        transaction,
                        schemaName,
                        queueName,
                        batchSize: batchSize,
                        waitTimeoutMs: waitTimeoutMs,
                        cancellationToken: stoppingToken).ConfigureAwait(false);

                    var postCommitActions = new List<Action>();
                    await processBatchAsync(
                        transaction,
                        batch,
                        postCommitActions,
                        stoppingToken).ConfigureAwait(false);

                    await transaction.CommitAsync(stoppingToken).ConfigureAwait(false);

                    if (outageAttempt > 0)
                    {
                        outageAttempt = 0;
                        logRecovered(logger);
                    }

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
            catch (Exception ex) when (stoppingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                bool isDeadlock = SqlTransientErrorDetector.IsDeadlock(ex);
                session?.ClearPoolOnTransientError(ex);

                TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                    outageAttempt,
                    options.SqlReconnectMinDelay,
                    options.SqlReconnectMaxDelay,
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
                if (session is not null)
                {
                    await session.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }
}
