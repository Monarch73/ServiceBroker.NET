using System.Collections.Concurrent;
using System.Globalization;
using System.Transactions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Result returned from a dedicated-dialog Service Broker Request/Response exchange (<c>FR-029</c>–<c>FR-031</c>).
/// </summary>
/// <param name="IsFault"><see langword="true"/> when the responder returned a canonical fault reply; otherwise <see langword="false"/>.</param>
/// <param name="EnvelopeJsonUtf8">The raw UTF-8 JSON response or fault envelope bytes.</param>
public sealed record BrokerRequestResult(bool IsFault, ReadOnlyMemory<byte> EnvelopeJsonUtf8);

/// <summary>
/// Manages dedicated per-request Service Broker dialogs and dual-mode per-service-replica reply endpoints
/// (dynamic <c>AutoCreate</c> queue/service OR pre-provisioned static <c>ReplyEndpointName</c> for least-privilege
/// <c>ValidateOnly</c>/<c>None</c> deployments; <c>ADR-009</c>, <c>OQ-03</c>, <c>FR-029</c>–<c>FR-031</c>).
/// </summary>
public sealed partial class ReplyEndpointManager : IHostedService, IDisposable
{
    /// <summary>Canonical logical message type URN for Request/Response remote fault replies (<c>SPEC-05</c> Section 5.2).</summary>
    public const string RequestFaultMessageTypeUrn = "urn:message:servicebroker.net:request-fault:v1";

    private readonly BrokerEngine _engine;
    private readonly IMessageSerializer _serializer;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger<ReplyEndpointManager> _logger;
    private readonly TimeProvider _timeProvider;

    private readonly ConcurrentDictionary<Guid, PendingRequest> _pending = new();
    private readonly SemaphoreSlim _initGate = new(1, 1);

    private CancellationTokenSource? _workerCts;
    private Task? _workerTask;
    private string? _replyQueueName;
    private string? _replyServiceUri;
    private bool _isDynamicReplyEndpoint;
    private volatile bool _initialized;
    private int _stopping;

    /// <summary>
    /// Initializes a new instance of the <see cref="ReplyEndpointManager"/> class.
    /// </summary>
    public ReplyEndpointManager(
        BrokerEngine engine,
        IMessageSerializer serializer,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<ReplyEndpointManager> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(logger);

        _engine = engine;
        _serializer = serializer;
        _systemHandler = systemHandler;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the active SQL reply queue name once initialized, or <see langword="null"/> if not yet initialized.</summary>
    public string? ReplyQueueName => _replyQueueName;

    /// <summary>Gets the active SQL Service Broker reply service URI once initialized, or <see langword="null"/> if not yet initialized.</summary>
    public string? ReplyServiceUri => _replyServiceUri;

    /// <summary>Gets whether this replica created a dynamic per-instance reply endpoint (dropped on clean shutdown).</summary>
    public bool IsDynamicReplyEndpoint => _isDynamicReplyEndpoint;

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        // Eagerly attach to pre-provisioned static reply endpoint when configured (zero DDL, OQ-03);
        // dynamic reply endpoints initialize lazily on first Request to avoid unnecessary DDL/connections when unused.
        if (!string.IsNullOrWhiteSpace(_engine.Options.ReplyEndpointName))
        {
            await EnsureInitializedAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        Interlocked.Exchange(ref _stopping, 1);

        // Wait for any in-flight lazy initialization to finish or observe _stopping before tearing down.
        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        CancellationTokenSource? workerCts;
        Task? workerTask;
        bool isDynamic;
        string? replyQueueName;
        string? replyServiceUri;
        try
        {
            workerCts = _workerCts;
            workerTask = _workerTask;
            isDynamic = _isDynamicReplyEndpoint;
            replyQueueName = _replyQueueName;
            replyServiceUri = _replyServiceUri;
        }
        finally
        {
            _initGate.Release();
        }

        // Fail any still-awaiting requests cleanly
        foreach (KeyValuePair<Guid, PendingRequest> kvp in _pending)
        {
            if (_pending.TryRemove(kvp.Key, out PendingRequest? pending))
            {
                pending.Tcs.TrySetCanceled(CancellationToken.None);
            }
        }

        if (workerCts is not null)
        {
            await workerCts.CancelAsync().ConfigureAwait(false);
        }

        if (workerTask is not null)
        {
            try
            {
                await workerTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected on shutdown.
            }
        }

        if (isDynamic && replyQueueName is not null && replyServiceUri is not null)
        {
            await TryDropDynamicReplyEndpointAsync(_engine.CurrentModel.SchemaName, replyQueueName, replyServiceUri, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Opens a dedicated one-shot Service Broker dialog with <c>LIFETIME</c> aligned to <paramref name="timeout"/>,
    /// sends the request envelope, and awaits the correlated response or remote fault reply (<c>FR-029</c>–<c>FR-031</c>).
    /// </summary>
    public async Task<BrokerRequestResult> SendRequestAsync(
        string? destinationEndpoint,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        if (timeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Request timeout must be greater than zero.");
        }

        await EnsureInitializedAsync(cancellationToken).ConfigureAwait(false);

        if (requestEnvelopeJsonUtf8.Length > _engine.Options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(requestEnvelopeJsonUtf8.Length, _engine.Options.MaxMessageSizeBytes);
        }

        MessageEnvelope incomingEnvelope = _serializer.DeserializeEnvelope(requestEnvelopeJsonUtf8);
        TopologyModel model = _engine.CurrentModel;

        string targetServiceUri = await ResolveRequestTargetServiceUriAsync(
            model,
            destinationEndpoint,
            incomingEnvelope.MessageTypes,
            cancellationToken).ConfigureAwait(false);

        // Stamp ResponseService & sb-message-kind = "request" on the envelope transmitted over SQL Service Broker
        var headers = new Dictionary<string, string>(incomingEnvelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.MessageKind] = "request",
        };

        MessageEnvelope stampedEnvelope = incomingEnvelope with
        {
            DestinationService = targetServiceUri,
            ResponseService = _replyServiceUri,
            Headers = headers,
        };
        ReadOnlyMemory<byte> stampedBytes = _serializer.SerializeEnvelope(stampedEnvelope);

        int lifetimeSeconds = Math.Max(2, (int)Math.Ceiling(timeout.TotalSeconds) + 5);
        var pending = new PendingRequest(
            incomingEnvelope.MessageId,
            timeout,
            new TaskCompletionSource<BrokerRequestResult>(TaskCreationOptions.RunContinuationsAsynchronously));

        Guid conversationHandle;
        await using (SqlConnection conn = await _engine.ConnectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false))
        await using (var tx = (SqlTransaction)await conn
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false))
        {
            Configuration.EndpointRoutingOptions? route = _engine.DialogPool.ResolveRoutingOptions(targetServiceUri);
            conversationHandle = await _engine.Transport.BeginDialogAsync(
                conn,
                tx,
                _replyServiceUri!,
                targetServiceUri,
                model.MessagingContractUri,
                enableEncryption: route?.EnableDialogEncryption ?? false,
                lifetimeSeconds: lifetimeSeconds,
                brokerInstanceSpecifier: route?.RemoteBrokerInstanceGuid?.ToString("D"),
                relatedConversationGroupId: route?.RelatedConversationGroupId,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            // Register awaiter BEFORE committing SQL transaction so fast responders cannot race
            _pending[conversationHandle] = pending;

            try
            {
                await _engine.Transport.SendAsync(
                    conn,
                    tx,
                    conversationHandle,
                    model.EnvelopeMessageTypeUri,
                    stampedBytes,
                    cancellationToken).ConfigureAwait(false);

                await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                _pending.TryRemove(conversationHandle, out _);
                throw;
            }
        }

        try
        {
            return await pending.Tcs.Task
                .WaitAsync(timeout, _timeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _pending.TryRemove(conversationHandle, out _);
            await SafeEndDialogAutonomouslyAsync(conversationHandle).ConfigureAwait(false);
            throw new RequestTimeoutException(incomingEnvelope.MessageId, timeout);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _pending.TryRemove(conversationHandle, out _);
            await SafeEndDialogAutonomouslyAsync(conversationHandle).ConfigureAwait(false);
            throw;
        }
    }

    private async Task EnsureInitializedAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _stopping) != 0)
        {
            throw new OperationCanceledException(cancellationToken);
        }

        if (_initialized)
        {
            return;
        }

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref _stopping) != 0)
            {
                throw new OperationCanceledException(cancellationToken);
            }

            if (_initialized)
            {
                return;
            }

            await _engine.InitializeAsync(cancellationToken).ConfigureAwait(false);
            TopologyModel model = _engine.CurrentModel;

            if (!string.IsNullOrWhiteSpace(model.StaticReplyQueueName)
                && !string.IsNullOrWhiteSpace(model.StaticReplyServiceUri))
            {
                _replyQueueName = model.StaticReplyQueueName;
                _replyServiceUri = model.StaticReplyServiceUri;
                _isDynamicReplyEndpoint = false;
            }
            else if (_engine.Options.ProvisioningMode == ProvisioningMode.AutoCreate)
            {
                string slug = Guid.NewGuid().ToString("N")[..12];
                string queueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_reply_{slug}");
                string serviceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(
                    $"{model.ServicePrefix}/services/{model.BrokerServiceName}/reply/{slug}");

                await CreateDynamicReplyEndpointAsync(model, queueName, serviceUri, cancellationToken)
                    .ConfigureAwait(false);

                _replyQueueName = queueName;
                _replyServiceUri = serviceUri;
                _isDynamicReplyEndpoint = true;
            }
            else
            {
                throw new ServiceBrokerConfigurationException(
                    $"Request/Response requires SqlServerTransportOptions.ReplyEndpointName to be configured when ProvisioningMode is '{_engine.Options.ProvisioningMode}' (zero-DDL least-privilege mode; ADR-009, OQ-03).");
            }

            _workerCts = new CancellationTokenSource();
            _workerTask = RunReplyReceiveLoopAsync(model.SchemaName, _replyQueueName, _workerCts.Token);
            _initialized = true;
            LogReplyEndpointReady(_logger, _replyServiceUri, _replyQueueName, _isDynamicReplyEndpoint ? "Dynamic" : "Static");
        }
        finally
        {
            _initGate.Release();
        }
    }

    private async Task<string> ResolveRequestTargetServiceUriAsync(
        TopologyModel model,
        string? destinationEndpoint,
        IReadOnlyList<string> messageTypes,
        CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(destinationEndpoint))
        {
            return _engine.ResolveTargetServiceUri(destinationEndpoint);
        }

        IReadOnlyList<string> subscribers = await _engine.Subscriptions
            .ResolveSubscriberServicesAsync(model.SchemaName, messageTypes, cancellationToken)
            .ConfigureAwait(false);

        if (subscribers.Count == 1)
        {
            return subscribers[0];
        }

        if (subscribers.Count == 0)
        {
            string primaryType = messageTypes.Count > 0 ? messageTypes[0] : "(unknown)";
            throw new ServiceBrokerConfigurationException(
                $"Cannot resolve destination endpoint for request '{primaryType}': no subscriber is registered in [sb].[Subscriptions] and no explicit destinationEndpoint was provided.");
        }

        throw new ServiceBrokerConfigurationException(
            $"Ambiguous destination for request: {subscribers.Count} endpoints subscribe to this request type. Specify an explicit destinationEndpoint in CreateRequestClient<TRequest>(destinationEndpoint).");
    }

    private async Task CreateDynamicReplyEndpointAsync(
        TopologyModel model,
        string queueName,
        string serviceUri,
        CancellationToken cancellationToken)
    {
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, queueName);
        string escapedService = SqlIdentifierValidator.EscapeBracketIdentifier(serviceUri);
        string escapedContract = SqlIdentifierValidator.EscapeBracketIdentifier(model.MessagingContractUri);

        using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using SqlConnection conn = await _engine.ConnectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var tx = (SqlTransaction)await conn
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        await using (var createQueueCmd = new SqlCommand(
            $"CREATE QUEUE {qualifiedQueue} WITH STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = ON);",
            conn,
            tx))
        {
            await createQueueCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (var createServiceCmd = new SqlCommand(
            $"CREATE SERVICE {escapedService} ON QUEUE {qualifiedQueue} ({escapedContract});",
            conn,
            tx))
        {
            await createServiceCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        suppress.Complete();
    }

    private async Task TryDropDynamicReplyEndpointAsync(
        string schemaName,
        string queueName,
        string serviceUri,
        CancellationToken cancellationToken)
    {
        try
        {
            string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
            string escapedService = SqlIdentifierValidator.EscapeBracketIdentifier(serviceUri);
            string escapedSchemaLit = schemaName.Replace("'", "''", StringComparison.Ordinal);
            string escapedQueueLit = queueName.Replace("'", "''", StringComparison.Ordinal);
            string escapedServiceLit = serviceUri.Replace("'", "''", StringComparison.Ordinal);

            using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await using SqlConnection conn = await _engine.ConnectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);

            await using var cmd = new SqlCommand(
                $"""
                 IF EXISTS (SELECT 1 FROM sys.services WHERE name = N'{escapedServiceLit}')
                     DROP SERVICE {escapedService};
                 IF EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{escapedSchemaLit}' AND q.name = N'{escapedQueueLit}')
                     DROP QUEUE {qualifiedQueue};
                 """,
                conn);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            suppress.Complete();
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException or OperationCanceledException)
        {
            // Best-effort cleanup on host shutdown.
        }
    }

    private async Task RunReplyReceiveLoopAsync(string schemaName, string queueName, CancellationToken stoppingToken)
    {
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
                        schemaName,
                        queueName,
                        batchSize: 10,
                        waitTimeoutMs: waitTimeoutMs,
                        cancellationToken: stoppingToken).ConfigureAwait(false);

                    if (outageAttempt > 0)
                    {
                        outageAttempt = 0;
                        LogReplyWorkerRecovered(_logger, queueName);
                    }

                    var endedHandles = new HashSet<Guid>();
                    var postCommitActions = new List<Action>();

                    foreach (ReceivedBrokerMessage message in batch)
                    {
                        if (endedHandles.Contains(message.ConversationHandle))
                        {
                            // Responder sent Reply + EndDialog in the same RECEIVE TOP(10) batch; handle was already ended in this transaction.
                            continue;
                        }

                        if (await _systemHandler.TryHandleAsync(
                                connection,
                                transaction,
                                message,
                                onEndDialog: (handle, _) =>
                                {
                                    postCommitActions.Add(() =>
                                    {
                                        if (_pending.TryRemove(handle, out PendingRequest? abandoned))
                                        {
                                            abandoned.Tcs.TrySetException(new RequestFaultException(
                                                abandoned.RequestMessageId,
                                                typeof(InvalidOperationException).FullName!,
                                                "Responder closed the request conversation without sending a response."));
                                        }
                                    });

                                    return Task.CompletedTask;
                                },
                                onDialogError: (handle, error, _) =>
                                {
                                    postCommitActions.Add(() =>
                                    {
                                        if (_pending.TryRemove(handle, out PendingRequest? failed))
                                        {
                                            Exception ex = error.Code == -8494
                                                ? new RequestTimeoutException(failed.RequestMessageId, failed.Timeout)
                                                : new RequestFaultException(
                                                    failed.RequestMessageId,
                                                    "SqlServer.ServiceBroker.Error",
                                                    string.Create(CultureInfo.InvariantCulture, $"Service Broker dialog error {error.Code}: {error.Description}"),
                                                    error.Code?.ToString(CultureInfo.InvariantCulture));
                                            failed.Tcs.TrySetException(ex);
                                        }
                                    });

                                    return Task.CompletedTask;
                                },
                                cancellationToken: stoppingToken).ConfigureAwait(false))
                        {
                            endedHandles.Add(message.ConversationHandle);
                            continue;
                        }

                        // Application reply or fault envelope received -> complete pending awaiter after SQL commit and close dialog cleanly!
                        bool isFault = DetectFaultEnvelope(message.MessageBody);
                        Guid replyHandle = message.ConversationHandle;
                        ReadOnlyMemory<byte> replyBody = message.MessageBody;
                        postCommitActions.Add(() =>
                        {
                            if (_pending.TryRemove(replyHandle, out PendingRequest? pending))
                            {
                                pending.Tcs.TrySetResult(new BrokerRequestResult(isFault, replyBody));
                            }
                        });

                        try
                        {
                            await _engine.Transport.EndConversationAsync(
                                connection,
                                transaction,
                                message.ConversationHandle,
                                cancellationToken: stoppingToken).ConfigureAwait(false);
                        }
                        catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
                        {
                            // Already closed.
                        }

                        endedHandles.Add(message.ConversationHandle);
                    }

                    await transaction.CommitAsync(stoppingToken).ConfigureAwait(false);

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

                LogReplyWorkerError(_logger, queueName, (int)delay.TotalMilliseconds, ex);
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

    private bool DetectFaultEnvelope(ReadOnlyMemory<byte> envelopeBytes)
    {
        try
        {
            MessageEnvelope env = _serializer.DeserializeEnvelope(envelopeBytes);
            if (string.Equals(env.MessageType, RequestFaultMessageTypeUrn, StringComparison.Ordinal))
            {
                return true;
            }

            if (env.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                && string.Equals(kind, "fault", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }
        catch (MessageSerializationException)
        {
            // Let client handle deserialization error cleanly.
        }

        return false;
    }

    private async Task SafeEndDialogAutonomouslyAsync(Guid conversationHandle)
    {
        try
        {
            using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await using SqlConnection conn = await _engine.ConnectionFactory
                .CreateOpenConnectionAsync(CancellationToken.None)
                .ConfigureAwait(false);
            await using var tx = (SqlTransaction)await conn
                .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, CancellationToken.None)
                .ConfigureAwait(false);

            await _engine.Transport.EndConversationAsync(conn, tx, conversationHandle, cancellationToken: CancellationToken.None)
                .ConfigureAwait(false);
            await tx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            suppress.Complete();
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            // Already closed.
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
        {
            // Best-effort cleanup on timeout/cancellation.
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _workerCts?.Dispose();
        _initGate.Dispose();
    }

    [LoggerMessage(
        EventId = 1006,
        Level = LogLevel.Information,
        Message = "Request/Response reply endpoint '{ReplyServiceUri}' on queue '{ReplyQueueName}' initialized ({Mode} mode).")]
    private static partial void LogReplyEndpointReady(ILogger logger, string replyServiceUri, string replyQueueName, string mode);

    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Warning,
        Message = "Reply receive worker for queue '{ReplyQueueName}' encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogReplyWorkerError(ILogger logger, string replyQueueName, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = 4002,
        Level = LogLevel.Information,
        Message = "Reply receive worker for queue '{ReplyQueueName}' recovered SQL connectivity cleanly.")]
    private static partial void LogReplyWorkerRecovered(ILogger logger, string replyQueueName);

    private sealed record PendingRequest(
        Guid RequestMessageId,
        TimeSpan Timeout,
        TaskCompletionSource<BrokerRequestResult> Tcs);
}
