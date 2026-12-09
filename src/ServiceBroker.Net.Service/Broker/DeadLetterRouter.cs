using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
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
/// (<c>//servicebroker.net/services/{endpoint}/dlq</c>) inside the active <c>RECEIVE</c> transaction using pooled
/// DLQ dialogs managed by <see cref="DialogPoolManager"/> (zero <c>WITH CLEANUP</c>, zero table queues).
/// </summary>
public sealed partial class DeadLetterRouter
{
    private const int DlqDialogSlotIndex = 0;
    private const int MaxJsonDepth = 64;

    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        MaxDepth = MaxJsonDepth,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DeadLetterRouter>? _logger;
    private readonly DialogPoolManager _dialogPool;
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
        ArgumentNullException.ThrowIfNull(dialogPool);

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
            DlqVersion: DeadLetterEnvelope.CurrentVersion,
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

    private Task SendRawToDlqDialogAsync(
        TopologyModel model,
        EndpointTopologyModel endpoint,
        SqlConnection connection,
        SqlTransaction transaction,
        ReadOnlyMemory<byte> dlqBytes,
        CancellationToken cancellationToken) =>
        _dialogPool.SendWithRecoveryAsync(
            model,
            connection,
            transaction,
            endpoint.DeadLetterServiceUri,
            DlqDialogSlotIndex,
            model.DlqMessageTypeUri,
            dlqBytes,
            contractUri: model.DlqContractUri,
            cancellationToken: cancellationToken);

    /// <summary>
    /// Deserializes a <see cref="DeadLetterEnvelope"/> from raw UTF-8 JSON bytes read from a native DLQ queue.
    /// </summary>
    public static DeadLetterEnvelope DeserializeDeadLetterEnvelope(ReadOnlyMemory<byte> body) =>
        JsonSerializer.Deserialize<DeadLetterEnvelope>(body.Span, DlqJsonOptions)
        ?? throw new MessageSerializationException("DeadLetterEnvelope JSON deserialized to null.");

    internal static FaultMetadata SanitizeFaultMetadata(FaultMetadata fault)
    {
        ArgumentNullException.ThrowIfNull(fault);

        string scrubbedMessage = SensitiveDataRedactor.ScrubSecrets(fault.Message);
        if (scrubbedMessage.Length > FaultMetadata.MaxFaultMessageLength)
        {
            scrubbedMessage = scrubbedMessage[..FaultMetadata.MaxFaultMessageLength];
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

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.MessageDeadLettered,
        EventName = "MessageDeadLettered",
        Level = LogLevel.Error,
        Message = "Message {MessageId} on endpoint '{EndpointName}' routed to native DLQ (Reason={Reason}, Exception={ExceptionType}).")]
    private static partial void LogMessageDeadLettered(ILogger logger, string endpointName, DeadLetterReason reason, Guid messageId, string exceptionType);
}
