using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Shared SQL Server <c>WAITFOR (RECEIVE)</c> loop with transient connection recovery, exponential backoff,
/// and strictly post-commit callback execution for system background workers.
/// </summary>
internal static partial class SqlQueueReceiveLoop
{
    private static readonly ConditionalWeakTable<ITopologyStateProvider, StartupCoordinatorState> StartupStates = new();

    public static Task<ITopologyModel?> TryInitializeTopologyAsync(
        ITopologyStateProvider topologyStateProvider,
        CancellationToken stoppingToken) =>
        TryInitializeTopologyCoreAsync(
            topologyStateProvider,
            new SqlServerTransportOptions(),
            NullLogger.Instance,
            TimeProvider.System,
            logError: null,
            stoppingToken);

    public static Task<ITopologyModel?> TryInitializeTopologyAsync(
        ITopologyStateProvider topologyStateProvider,
        SqlServerTransportOptions options,
        ILogger logger,
        TimeProvider timeProvider,
        CancellationToken stoppingToken) =>
        TryInitializeTopologyCoreAsync(
            topologyStateProvider,
            options,
            logger,
            timeProvider,
            logError: null,
            stoppingToken);

    public static Task<ITopologyModel?> TryInitializeTopologyAsync(
        ITopologyStateProvider topologyStateProvider,
        SqlServerTransportOptions options,
        ILogger logger,
        TimeProvider timeProvider,
        Action<ILogger, int, Exception> logError,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(logError);
        return TryInitializeTopologyCoreAsync(
            topologyStateProvider,
            options,
            logger,
            timeProvider,
            logError,
            stoppingToken);
    }

    private static async Task<ITopologyModel?> TryInitializeTopologyCoreAsync(
        ITopologyStateProvider topologyStateProvider,
        SqlServerTransportOptions options,
        ILogger logger,
        TimeProvider timeProvider,
        Action<ILogger, int, Exception>? logError,
        CancellationToken stoppingToken)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(timeProvider);

        StartupCoordinatorState state = StartupStates.GetValue(topologyStateProvider, static _ => new StartupCoordinatorState());

        try
        {
            await state.Gate.WaitAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return null;
        }

        try
        {
            if (state.Completed || topologyStateProvider.IsInitialized)
            {
                state.Completed = true;
                return topologyStateProvider.CurrentModel;
            }

            state.TerminalFailure?.Throw();

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await topologyStateProvider.InitializeAsync(stoppingToken).ConfigureAwait(false);
                    state.Completed = true;

                    if (state.WaitingLogged && !state.ReadyAfterWaitLogged)
                    {
                        state.ReadyAfterWaitLogged = true;
                        if (logger.IsEnabled(LogLevel.Information))
                        {
                            TimeSpan totalElapsed = state.WaitStartedTimestamp.HasValue
                                ? timeProvider.GetElapsedTime(state.WaitStartedTimestamp.Value)
                                : TimeSpan.Zero;
                            double elapsedSeconds = Math.Round(totalElapsed.TotalSeconds, 1);
                            LogStartupSqlReady(logger, elapsedSeconds, state.Attempt);
                        }
                    }

                    return topologyStateProvider.CurrentModel;
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return null;
                }
                catch (ObjectDisposedException) when (stoppingToken.IsCancellationRequested)
                {
                    return null;
                }
                catch (Exception ex) when (stoppingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))
                {
                    return null;
                }
                catch (Exception ex)
                {
                    SqlStartupErrorCategory category = SqlTransientErrorDetector.ClassifyStartupError(ex);
                    if (category == SqlStartupErrorCategory.Permanent)
                    {
                        state.TerminalFailure = ExceptionDispatchInfo.Capture(ex);
                        throw;
                    }

                    long nowTs = timeProvider.GetTimestamp();
                    string summary = SqlTransientErrorDetector.FormatSafeSummary(ex);
                    TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                        state.Attempt++,
                        options.SqlReconnectMinDelay,
                        options.SqlReconnectMaxDelay,
                        SqlTransientErrorDetector.IsDeadlock(ex));

                    if (category == SqlStartupErrorCategory.AmbiguousLogin)
                    {
                        state.AmbiguousLoginStartedTimestamp ??= nowTs;
                        state.WaitStartedTimestamp ??= nowTs;
                        TimeSpan loginElapsed = timeProvider.GetElapsedTime(state.AmbiguousLoginStartedTimestamp.Value);
                        TimeSpan loginTimeout = options.SqlStartupLoginRetryTimeout;

                        if (loginElapsed >= loginTimeout)
                        {
                            var terminalEx = new ServiceBrokerConfigurationException(
                                $"SQL Server startup login/database check failed after {loginElapsed.TotalSeconds:F1}s " +
                                $"(SqlStartupLoginRetryTimeout={loginTimeout.TotalSeconds:F1}s). {summary}",
                                ex);
                            state.TerminalFailure = ExceptionDispatchInfo.Capture(terminalEx);
                            throw terminalEx;
                        }

                        TimeSpan remaining = loginTimeout - loginElapsed;
                        if (delay > remaining)
                        {
                            delay = remaining;
                        }

                        if (!state.AmbiguousLoginWarningLogged)
                        {
                            state.WaitingLogged = true;
                            state.AmbiguousLoginWarningLogged = true;
                            LogStartupWaitingForSql(logger, (int)delay.TotalMilliseconds, summary);
                        }
                        else
                        {
                            LogStartupRetryAttempt(logger, state.Attempt, (int)delay.TotalMilliseconds, summary);
                        }
                    }
                    else
                    {
                        state.AmbiguousLoginStartedTimestamp = null;
                        state.AmbiguousLoginWarningLogged = false;
                        state.WaitStartedTimestamp ??= nowTs;

                        if (!state.WaitingLogged)
                        {
                            state.WaitingLogged = true;
                            LogStartupWaitingForSql(logger, (int)delay.TotalMilliseconds, summary);
                        }
                        else
                        {
                            LogStartupRetryAttempt(logger, state.Attempt, (int)delay.TotalMilliseconds, summary);
                        }
                    }

                    logError?.Invoke(logger, (int)delay.TotalMilliseconds, ex);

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
        finally
        {
            state.Gate.Release();
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.BrokerStartupWaitingForSql,
        EventName = "BrokerStartupWaitingForSql",
        Level = LogLevel.Warning,
        Message = "Waiting for SQL Server during startup; retrying in {DelayMs} ms. Cause: {Summary}")]
    private static partial void LogStartupWaitingForSql(ILogger logger, int delayMs, string summary);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.BrokerStartupSqlReady,
        EventName = "BrokerStartupSqlReady",
        Level = LogLevel.Information,
        Message = "SQL Server startup initialization succeeded after {ElapsedSeconds}s ({Attempts} retry attempt(s)).")]
    private static partial void LogStartupSqlReady(ILogger logger, double elapsedSeconds, int attempts);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.BrokerStartupRetryAttempt,
        EventName = "BrokerStartupRetryAttempt",
        Level = LogLevel.Debug,
        Message = "Startup SQL Server retry attempt {Attempt} failed; next retry in {DelayMs} ms. Cause: {Summary}")]
    private static partial void LogStartupRetryAttempt(ILogger logger, int attempt, int delayMs, string summary);

    private sealed class StartupCoordinatorState
    {
        public SemaphoreSlim Gate { get; } = new(1, 1);
        public bool Completed { get; set; }
        public ExceptionDispatchInfo? TerminalFailure { get; set; }
        public bool WaitingLogged { get; set; }
        public bool AmbiguousLoginWarningLogged { get; set; }
        public bool ReadyAfterWaitLogged { get; set; }
        public int Attempt { get; set; }
        public long? WaitStartedTimestamp { get; set; }
        public long? AmbiguousLoginStartedTimestamp { get; set; }
    }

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
