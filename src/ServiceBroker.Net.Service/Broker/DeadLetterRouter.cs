using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Transactions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Tier 4 native Service Broker Dead-Letter Queue router (<c>FR-038</c>, <c>ADR-008</c>).
/// Sends structured <see cref="DeadLetterEnvelope"/> payloads onto each endpoint's paired native DLQ service
/// (<c>//servicebroker.net/services/{endpoint}/dlq</c>) inside the active <c>RECEIVE</c> transaction using autonomously
/// managed DLQ dialogs (zero <c>WITH CLEANUP</c>, zero table queues).
/// </summary>
public sealed partial class DeadLetterRouter : IDisposable
{
    private const int MaxFaultMessageLength = 2_048;

    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        MaxDepth = 64,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DeadLetterRouter>? _logger;
    private readonly DialogPoolManager? _dialogPool;

    private readonly ConcurrentDictionary<string, Guid> _dlqHandles = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _dlqLocks = new(StringComparer.OrdinalIgnoreCase);
    private long _deadLetteredCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="DeadLetterRouter"/> class.
    /// </summary>
    public DeadLetterRouter(
        ISqlConnectionFactory connectionFactory,
        IServiceBrokerTransport transport,
        ILogger<DeadLetterRouter>? logger = null,
        TimeProvider? timeProvider = null,
        DialogPoolManager? dialogPool = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transport);

        _connectionFactory = connectionFactory;
        _transport = transport;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _dialogPool = dialogPool;
    }

    /// <summary>Gets the cumulative count of messages routed to native Dead-Letter Queues.</summary>
    public long DeadLetteredCount => Volatile.Read(ref _deadLetteredCount);

    /// <summary>
    /// Routes a failed, unhandled, corrupt, expired, or poison-quarantined message to <paramref name="endpoint"/>'s
    /// native Dead-Letter Service on the caller's active <paramref name="transaction"/>.
    /// </summary>
    public async Task SendToDeadLetterAsync(
        TopologyModel model,
        EndpointTopologyModel endpoint,
        SqlConnection connection,
        SqlTransaction transaction,
        ReceivedBrokerMessage receivedMessage,
        MessageEnvelope? parsedEnvelope,
        DeadLetterReason reason,
        FaultMetadata fault,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(receivedMessage);
        ArgumentNullException.ThrowIfNull(fault);

        DateTimeOffset now = _timeProvider.GetUtcNow();
        FaultMetadata sanitizedFault = SanitizeFaultMetadata(fault);
        MessageEnvelope? enrichedEnvelope = parsedEnvelope is null
            ? null
            : EnrichEnvelopeWithFaultHeaders(parsedEnvelope, endpoint.EndpointName, sanitizedFault, now);

        string? rawBodyBase64 = parsedEnvelope is null && !receivedMessage.MessageBody.IsEmpty
            ? Convert.ToBase64String(receivedMessage.MessageBody.Span)
            : null;

        var dlqEnvelope = new DeadLetterEnvelope(
            DlqVersion: "1.0",
            DeadLetteredAt: now,
            Reason: reason,
            OriginalEndpoint: endpoint.EndpointName,
            OriginalService: endpoint.ServiceUri,
            OriginalConversationHandle: receivedMessage.ConversationHandle,
            OriginalMessageSequenceNumber: receivedMessage.MessageSequenceNumber,
            Fault: sanitizedFault,
            OriginalEnvelope: enrichedEnvelope,
            RawBodyBase64: rawBodyBase64);

        byte[] dlqBytes = JsonSerializer.SerializeToUtf8Bytes(dlqEnvelope, DlqJsonOptions);

        await SendRawToDlqDialogAsync(model, endpoint, connection, transaction, dlqBytes, cancellationToken)
            .ConfigureAwait(false);

        Interlocked.Increment(ref _deadLetteredCount);
        ServiceBrokerMetrics.RecordMessageDeadLettered(endpoint.EndpointName, reason);
        if (_logger is not null)
        {
            LogMessageDeadLettered(_logger, endpoint.EndpointName, reason, parsedEnvelope?.MessageId ?? Guid.Empty, fault.ExceptionType);
        }
    }

    /// <summary>
    /// Requeues a previously dead-lettered raw payload verbatim back onto <paramref name="endpoint"/>'s native
    /// Dead-Letter Service on the caller's active <paramref name="transaction"/> without re-wrapping or incrementing
    /// DLQ fault counters.
    /// </summary>
    public async Task RequeueRawDeadLetterAsync(
        TopologyModel model,
        EndpointTopologyModel endpoint,
        SqlConnection connection,
        SqlTransaction transaction,
        ReadOnlyMemory<byte> rawDlqBody,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        await SendRawToDlqDialogAsync(model, endpoint, connection, transaction, rawDlqBody, cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task SendRawToDlqDialogAsync(
        TopologyModel model,
        EndpointTopologyModel endpoint,
        SqlConnection connection,
        SqlTransaction transaction,
        ReadOnlyMemory<byte> dlqBytes,
        CancellationToken cancellationToken)
    {
        if (_dialogPool is not null)
        {
            DialogPoolManager.CachedDialogSlot slot = await _dialogPool
                .AcquireSlotAsync(model, endpoint.DeadLetterServiceUri, slotIndex: 0, contractUri: model.DlqContractUri, cancellationToken)
                .ConfigureAwait(false);

            try
            {
                await _transport.SendAsync(
                    connection,
                    transaction,
                    slot.ConversationHandle,
                    model.DlqMessageTypeUri,
                    dlqBytes,
                    cancellationToken).ConfigureAwait(false);

                slot.IncrementMessageCount();
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                DialogPoolManager.CachedDialogSlot replacement = await _dialogPool
                    .RecoverBrokenSlotAsync(
                        model,
                        endpoint.DeadLetterServiceUri,
                        slotIndex: 0,
                        failedHandle: slot.ConversationHandle,
                        contractUri: model.DlqContractUri,
                        cancellationToken)
                    .ConfigureAwait(false);

                await _transport.SendAsync(
                    connection,
                    transaction,
                    replacement.ConversationHandle,
                    model.DlqMessageTypeUri,
                    dlqBytes,
                    cancellationToken).ConfigureAwait(false);

                replacement.IncrementMessageCount();
            }

            return;
        }

        Guid dlqHandle = await GetOrCreateDlqDialogAsync(model, endpoint.DeadLetterServiceUri, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            await _transport.SendAsync(
                connection,
                transaction,
                dlqHandle,
                model.DlqMessageTypeUri,
                dlqBytes,
                cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            _dlqHandles.TryRemove(KeyValuePair.Create(endpoint.DeadLetterServiceUri, dlqHandle));
            Guid replacement = await GetOrCreateDlqDialogAsync(model, endpoint.DeadLetterServiceUri, cancellationToken)
                .ConfigureAwait(false);
            await _transport.SendAsync(
                connection,
                transaction,
                replacement,
                model.DlqMessageTypeUri,
                dlqBytes,
                cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Deserializes a <see cref="DeadLetterEnvelope"/> from raw UTF-8 JSON bytes read from a native DLQ queue.
    /// </summary>
    public static DeadLetterEnvelope DeserializeDeadLetterEnvelope(ReadOnlyMemory<byte> body) =>
        JsonSerializer.Deserialize<DeadLetterEnvelope>(body.Span, DlqJsonOptions)
        ?? throw new MessageSerializationException("DeadLetterEnvelope JSON deserialized to null.");

    private async Task<Guid> GetOrCreateDlqDialogAsync(
        TopologyModel model,
        string dlqServiceUri,
        CancellationToken cancellationToken)
    {
        if (_dlqHandles.TryGetValue(dlqServiceUri, out Guid existing))
        {
            return existing;
        }

        SemaphoreSlim gate = _dlqLocks.GetOrAdd(dlqServiceUri, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_dlqHandles.TryGetValue(dlqServiceUri, out existing))
            {
                return existing;
            }

            // Autonomous dialog creation outside caller receive transaction (ADR-008 / ADR-011)
            using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await using SqlConnection conn = await _connectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);
            await using var tx = (SqlTransaction)await conn
                .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
                .ConfigureAwait(false);

            Guid handle = await _transport.BeginDialogAsync(
                conn,
                tx,
                model.BusInitiatorServiceUri,
                dlqServiceUri,
                model.DlqContractUri,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            suppress.Complete();

            _dlqHandles[dlqServiceUri] = handle;
            return handle;
        }
        finally
        {
            gate.Release();
        }
    }

    internal static FaultMetadata SanitizeFaultMetadata(FaultMetadata fault)
    {
        ArgumentNullException.ThrowIfNull(fault);

        string scrubbedMessage = SensitiveDataRedactor.ScrubSecrets(fault.Message);
        if (scrubbedMessage.Length > MaxFaultMessageLength)
        {
            scrubbedMessage = scrubbedMessage[..MaxFaultMessageLength];
        }

        string? scrubbedStackTrace = string.IsNullOrWhiteSpace(fault.StackTrace)
            ? null
            : SensitiveDataRedactor.ScrubSecrets(fault.StackTrace);

        return fault with
        {
            Message = scrubbedMessage,
            StackTrace = scrubbedStackTrace,
        };
    }

    internal static MessageEnvelope EnrichEnvelopeWithFaultHeaders(
        MessageEnvelope envelope,
        string endpointName,
        FaultMetadata fault,
        DateTimeOffset deadLetteredAt)
    {
        var headers = new Dictionary<string, string>(envelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.OriginalEndpoint] = endpointName,
            [ServiceBrokerHeaders.OriginalMessageId] = envelope.MessageId.ToString("D"),
            [ServiceBrokerHeaders.FaultExceptionType] = fault.ExceptionType,
            [ServiceBrokerHeaders.FaultMessage] = fault.Message,
            [ServiceBrokerHeaders.FaultTimestamp] = deadLetteredAt.ToString("O", CultureInfo.InvariantCulture),
            [ServiceBrokerHeaders.FaultHost] = fault.HostName,
            [ServiceBrokerHeaders.RetryCount] = fault.RetryAttempts.ToString(CultureInfo.InvariantCulture),
            [ServiceBrokerHeaders.RedeliveryCount] = fault.RedeliveryAttempts.ToString(CultureInfo.InvariantCulture),
        };

        if (!string.IsNullOrWhiteSpace(fault.StackTrace))
        {
            headers[ServiceBrokerHeaders.FaultStackTrace] = fault.StackTrace;
        }

        return envelope with { Headers = headers };
    }

    /// <inheritdoc />
    public void Dispose()
    {
        foreach (SemaphoreSlim gate in _dlqLocks.Values)
        {
            gate.Dispose();
        }

        _dlqLocks.Clear();
        _dlqHandles.Clear();
    }

    [LoggerMessage(
        EventId = 3001,
        EventName = "MessageDeadLettered",
        Level = LogLevel.Error,
        Message = "Message {MessageId} on endpoint '{EndpointName}' routed to native DLQ (Reason={Reason}, Exception={ExceptionType}).")]
    private static partial void LogMessageDeadLettered(ILogger logger, string endpointName, DeadLetterReason reason, Guid messageId, string exceptionType);
}
