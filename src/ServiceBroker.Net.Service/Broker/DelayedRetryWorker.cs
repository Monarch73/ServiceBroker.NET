using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Event-driven background worker awaiting native SQL Server <c>http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer</c>
/// wakeups on <c>[sb].[q_retry]</c> via <c>WAITFOR (RECEIVE)</c> (strictly zero table polling; <c>ADR-001</c>, <c>ADR-008</c>, <c>FR-037</c>).
/// </summary>
public sealed partial class DelayedRetryWorker : BackgroundService
{
    private readonly BrokerEngine _engine;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger<DelayedRetryWorker> _logger;
    private readonly TimeProvider _timeProvider;
    private long _redeliveredCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="DelayedRetryWorker"/> class.
    /// </summary>
    public DelayedRetryWorker(
        BrokerEngine engine,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<DelayedRetryWorker> logger,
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

    /// <summary>Gets the cumulative count of delayed messages re-enqueued upon <c>DialogTimer</c> expiration.</summary>
    public long RedeliveredCount => Volatile.Read(ref _redeliveredCount);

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
        string stateTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.DelayedRetryStateTableName);

        await SqlQueueReceiveLoop.RunAsync(
            _engine,
            model.SchemaName,
            model.RetryQueueName,
            _logger,
            _timeProvider,
            static logger => LogWorkerRecovered(logger),
            static (logger, delayMs, ex) => LogWorkerError(logger, delayMs, ex),
            (connection, transaction, batch, _, ct) =>
                ProcessRetryBatchAsync(connection, transaction, stateTable, batch, ct),
            stoppingToken).ConfigureAwait(false);
    }

    private async Task ProcessRetryBatchAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string stateTable,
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
                await ProcessDialogTimerAsync(connection, transaction, stateTable, message.ConversationHandle, cancellationToken)
                    .ConfigureAwait(false);
                endedHandles.Add(message.ConversationHandle);
                continue;
            }

            if (await _systemHandler.TryHandleAsync(
                    connection,
                    transaction,
                    message,
                    cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                endedHandles.Add(message.ConversationHandle);
            }
        }
    }

    private async Task ProcessDialogTimerAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string stateTable,
        Guid timerHandle,
        CancellationToken cancellationToken)
    {
        string? targetService = null;
        string? partitionKey = null;
        byte[]? envelopeBody = null;

        await using (var deleteCmd = new SqlCommand(
            $"""
             DELETE FROM {stateTable}
             OUTPUT DELETED.[TargetService], DELETED.[PartitionKey], DELETED.[EnvelopeBody]
             WHERE [ConversationHandle] = @handle;
             """,
            connection,
            transaction))
        {
            deleteCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = timerHandle });
            await using SqlDataReader reader = await deleteCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                targetService = reader.GetString(0);
                partitionKey = await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(1);
                envelopeBody = reader.GetFieldValue<byte[]>(2);
            }
        }

        if (targetService is not null && envelopeBody is not null)
        {
            await _engine.SendOnTransactionAsync(
                connection,
                transaction,
                targetService,
                envelopeBody,
                partitionKey,
                cancellationToken).ConfigureAwait(false);
            Interlocked.Increment(ref _redeliveredCount);
        }

        try
        {
            await _engine.Transport.EndConversationAsync(connection, transaction, timerHandle, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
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
