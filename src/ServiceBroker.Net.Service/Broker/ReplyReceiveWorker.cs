using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Executes the SQL Server <c>WAITFOR (RECEIVE)</c> loop on the replica's reply queue, routing system
/// <c>EndDialog</c>/<c>Error</c> notifications and application reply/fault envelopes to <see cref="PendingRequestRegistry"/>
/// strictly after SQL commit.
/// </summary>
internal sealed partial class ReplyReceiveWorker
{
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly PendingRequestRegistry _pendingRequests;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="ReplyReceiveWorker"/> class.
    /// </summary>
    public ReplyReceiveWorker(
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        IMessageSerializer serializer,
        ServiceBrokerSystemMessageHandler systemHandler,
        PendingRequestRegistry pendingRequests,
        ILogger<ReplyReceiveWorker>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(pendingRequests);

        _transactionFactory = transactionFactory;
        _transport = transport;
        _options = options.Value;
        _serializer = serializer;
        _systemHandler = systemHandler;
        _pendingRequests = pendingRequests;
        _logger = logger ?? (ILogger)NullLogger<ReplyReceiveWorker>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Runs the continuous reply queue receive loop until <paramref name="stoppingToken"/> is cancelled.
    /// </summary>
    public Task RunAsync(string schemaName, string queueName, CancellationToken stoppingToken) =>
        SqlQueueReceiveLoop.RunAsync(
            _transactionFactory,
            _transport,
            _options,
            schemaName,
            queueName,
            _logger,
            _timeProvider,
            logger => LogReplyWorkerRecovered(logger, queueName),
            (logger, delayMs, ex) => LogReplyWorkerError(logger, queueName, delayMs, ex),
            ProcessReplyBatchAsync,
            stoppingToken);

    internal async Task ProcessReplyBatchAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        var endedHandles = new HashSet<Guid>();

        foreach (ReceivedBrokerMessage message in batch)
        {
            if (endedHandles.Contains(message.ConversationHandle))
            {
                // Responder sent Reply + EndDialog in the same RECEIVE batch; handle was already ended in this transaction.
                continue;
            }

            if (await _systemHandler.TryHandleAsync(
                    transaction,
                    message,
                    onEndDialog: (handle, _) =>
                    {
                        postCommitActions.Add(() => _pendingRequests.CompleteAbandoned(handle));
                        return Task.CompletedTask;
                    },
                    onDialogError: (handle, error, _) =>
                    {
                        postCommitActions.Add(() => _pendingRequests.CompleteDialogError(handle, error));
                        return Task.CompletedTask;
                    },
                    cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                endedHandles.Add(message.ConversationHandle);
                continue;
            }

            // Application reply or fault envelope received -> complete pending awaiter after SQL commit and close dialog cleanly.
            bool isFault = DetectFaultEnvelope(message.MessageBody);
            Guid replyHandle = message.ConversationHandle;
            ReadOnlyMemory<byte> replyBody = message.MessageBody;
            postCommitActions.Add(() => _pendingRequests.CompleteReply(replyHandle, new BrokerRequestResult(isFault, replyBody)));

            try
            {
                await _transport.EndConversationAsync(
                    transaction,
                    message.ConversationHandle,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Already closed.
            }

            endedHandles.Add(message.ConversationHandle);
        }
    }

    private bool DetectFaultEnvelope(ReadOnlyMemory<byte> envelopeBytes)
    {
        try
        {
            MessageEnvelope env = _serializer.DeserializeEnvelope(envelopeBytes);
            if (string.Equals(env.MessageType, RequestFaultPayload.MessageTypeUrn, StringComparison.Ordinal))
            {
                return true;
            }

            if (env.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                && string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Fault, StringComparison.OrdinalIgnoreCase))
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

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReplyWorkerTransientOutage,
        Level = LogLevel.Warning,
        Message = "Reply receive worker for queue '{ReplyQueueName}' encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogReplyWorkerError(ILogger logger, string replyQueueName, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReplyWorkerConnectivityRecovered,
        Level = LogLevel.Information,
        Message = "Reply receive worker for queue '{ReplyQueueName}' recovered SQL connectivity cleanly.")]
    private static partial void LogReplyWorkerRecovered(ILogger logger, string replyQueueName);
}
