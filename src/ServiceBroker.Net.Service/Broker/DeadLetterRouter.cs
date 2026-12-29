using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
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
/// DLQ dialogs managed by <see cref="IDialogPool"/> (zero <c>WITH CLEANUP</c>, zero table queues).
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
    private readonly IDialogPool _dialogPool;
    private readonly EndpointRoutingResolver? _routingResolver;
    private long _deadLetteredCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="DeadLetterRouter"/> class.
    /// </summary>
    /// <param name="dialogPool">The dialog pool used to send messages onto native DLQ dialogs.</param>
    /// <param name="logger">Optional logger for structured dead-letter diagnostics.</param>
    /// <param name="timeProvider">Optional time provider for deterministic UTC timestamps.</param>
    /// <param name="routingResolver">Optional routing resolver used to inspect per-endpoint custom <c>DeadLetterEndpoint</c> overrides.</param>
    public DeadLetterRouter(
        IDialogPool dialogPool,
        ILogger<DeadLetterRouter>? logger = null,
        TimeProvider? timeProvider = null,
        EndpointRoutingResolver? routingResolver = null)
    {
        ArgumentNullException.ThrowIfNull(dialogPool);

        _dialogPool = dialogPool;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _routingResolver = routingResolver;
    }

    /// <summary>Gets the cumulative count of messages routed to native Dead-Letter Queues.</summary>
    public long DeadLetteredCount => Volatile.Read(ref _deadLetteredCount);

    /// <summary>
    /// Routes a failed, unhandled, corrupt, expired, or poison-quarantined message to <paramref name="endpoint"/>'s
    /// native Dead-Letter Service (or its configured custom <c>DeadLetterEndpoint</c>'s paired DLQ service)
    /// on the caller's active <paramref name="transaction"/>.
    /// </summary>
    public async Task SendToDeadLetterAsync(
        ITopologyModel model,
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage receivedMessage,
        MessageEnvelope? parsedEnvelope,
        DeadLetterReason reason,
        FaultMetadata fault,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);

        CanonicalDialogSend? send = PrepareDeadLetterSend(model, endpoint, receivedMessage, parsedEnvelope, reason, fault);
        if (send is not { } prepared)
        {
            return;
        }

        string? customDeadLetterEndpoint = endpoint.DeadLetterEndpoint
            ?? _routingResolver?.Resolve(endpoint.EndpointName)?.DeadLetterEndpoint;

        try
        {
            await SendRawToDlqDialogAsync(model, prepared.TargetServiceUri, transaction, prepared.PayloadBytes, cancellationToken)
                .ConfigureAwait(false);
            prepared.OnSent?.Invoke();
        }
        catch (EndpointNotFoundException ex) when (!string.IsNullOrWhiteSpace(customDeadLetterEndpoint))
        {
            if (endpoint.HasDeadLetterQueue)
            {
                if (_logger is not null)
                {
                    LogCustomDeadLetterFallback(_logger, endpoint.EndpointName, customDeadLetterEndpoint.Trim(), reason, ex.EndpointName);
                }

                await SendRawToDlqDialogAsync(model, endpoint.DeadLetterServiceUri, transaction, prepared.PayloadBytes, cancellationToken)
                    .ConfigureAwait(false);
                prepared.OnSent?.Invoke();
            }
            else if (_logger is not null)
            {
                LogCustomDeadLetterFallback(_logger, endpoint.EndpointName, customDeadLetterEndpoint.Trim(), reason, ex.EndpointName);
            }
        }
    }

    internal CanonicalDialogSend? PrepareDeadLetterSend(
        ITopologyModel model,
        EndpointTopologyModel endpoint,
        ReceivedBrokerMessage receivedMessage,
        MessageEnvelope? parsedEnvelope,
        DeadLetterReason reason,
        FaultMetadata fault)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(receivedMessage);
        ArgumentNullException.ThrowIfNull(fault);

        string? customDeadLetterEndpoint = endpoint.DeadLetterEndpoint
            ?? _routingResolver?.Resolve(endpoint.EndpointName)?.DeadLetterEndpoint;
        string targetDlqServiceUri;
        if (!string.IsNullOrWhiteSpace(customDeadLetterEndpoint))
        {
            string normalizedTarget = customDeadLetterEndpoint.Trim();
            if (string.Equals(normalizedTarget, endpoint.EndpointName, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException(
                    $"Endpoint '{endpoint.EndpointName}' cannot route dead-letters to itself ('{normalizedTarget}').");
            }

            targetDlqServiceUri = TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, normalizedTarget);
            customDeadLetterEndpoint = normalizedTarget;
        }
        else if (!endpoint.HasDeadLetterQueue)
        {
            if (_logger is not null)
            {
                Guid messageId = parsedEnvelope?.MessageId ?? Guid.Empty;
                LogTemporaryDeadLetterSkipped(_logger, endpoint.EndpointName, reason, messageId, fault.ExceptionType);
            }

            return null;
        }
        else
        {
            targetDlqServiceUri = endpoint.DeadLetterServiceUri;
            customDeadLetterEndpoint = null;
        }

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
        Guid dlqMessageId = parsedEnvelope?.MessageId ?? Guid.Empty;

        string? fallbackTargetServiceUri = customDeadLetterEndpoint is not null && endpoint.HasDeadLetterQueue
            ? endpoint.DeadLetterServiceUri
            : null;
        bool skipIfMissing = customDeadLetterEndpoint is not null && !endpoint.HasDeadLetterQueue;

        Action<EndpointNotFoundException>? onFallbackOrSkip = customDeadLetterEndpoint is null
            ? null
            : ex =>
            {
                if (_logger is not null)
                {
                    LogCustomDeadLetterFallback(_logger, endpoint.EndpointName, customDeadLetterEndpoint, reason, ex.EndpointName);
                }
            };

        return new CanonicalDialogSend(
            TargetServiceUri: targetDlqServiceUri,
            SlotIndex: DlqDialogSlotIndex,
            MessageTypeUri: model.DlqMessageTypeUri,
            PayloadBytes: dlqBytes,
            ContractUri: model.DlqContractUri,
            OriginalSequence: 0,
            OnSent: () =>
            {
                Interlocked.Increment(ref _deadLetteredCount);
                ServiceBrokerMetrics.RecordMessageDeadLettered(endpoint.MetricEndpointName, reason);
                if (_logger is not null)
                {
                    if (customDeadLetterEndpoint is not null)
                    {
                        LogMessageDeadLetteredToCustomEndpoint(
                            _logger,
                            dlqMessageId,
                            endpoint.EndpointName,
                            customDeadLetterEndpoint,
                            reason,
                            fault.ExceptionType);
                    }
                    else
                    {
                        LogMessageDeadLettered(_logger, endpoint.EndpointName, reason, dlqMessageId, fault.ExceptionType);
                    }
                }
            },
            SkipIfEndpointNotFound: skipIfMissing,
            OnSkippedMissingEndpoint: skipIfMissing ? onFallbackOrSkip : null,
            FallbackTargetServiceUri: fallbackTargetServiceUri,
            OnFallbackUsed: fallbackTargetServiceUri is not null ? onFallbackOrSkip : null);
    }

    /// <summary>
    /// Requeues a previously dead-lettered raw payload verbatim back onto <paramref name="endpoint"/>'s native
    /// Dead-Letter Service on the caller's active <paramref name="transaction"/> without re-wrapping, redirecting
    /// through <c>DeadLetterEndpoint</c>, or incrementing DLQ fault counters.
    /// </summary>
    public async Task RequeueRawDeadLetterAsync(
        ITopologyModel model,
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReadOnlyMemory<byte> rawDlqBody,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(transaction);

        await SendRawToDlqDialogAsync(model, endpoint.DeadLetterServiceUri, transaction, rawDlqBody, cancellationToken)
            .ConfigureAwait(false);
    }

    private Task SendRawToDlqDialogAsync(
        ITopologyModel model,
        string deadLetterServiceUri,
        IBrokerTransactionContext transaction,
        ReadOnlyMemory<byte> dlqBytes,
        CancellationToken cancellationToken) =>
        _dialogPool.SendWithRecoveryAsync(
            model,
            transaction,
            deadLetterServiceUri,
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

        string scrubbedMessage = RequestFaultEnvelopeFactory.ScrubAndTruncateFaultMessage(fault.Message);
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

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.MessageDeadLetteredToCustomEndpoint,
        EventName = "MessageDeadLetteredToCustomEndpoint",
        Level = LogLevel.Error,
        Message = "Message {MessageId} on endpoint '{EndpointName}' routed to custom DLQ endpoint '{DeadLetterEndpoint}' (Reason={Reason}, Exception={ExceptionType}).")]
    private static partial void LogMessageDeadLetteredToCustomEndpoint(
        ILogger logger,
        Guid messageId,
        string endpointName,
        string deadLetterEndpoint,
        DeadLetterReason reason,
        string exceptionType);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointDeadLetterSkipped,
        EventName = "TemporaryEndpointDeadLetterSkipped",
        Level = LogLevel.Information,
        Message = "Skipped native DLQ write for message {MessageId} on DLQ-less temporary endpoint '{EndpointName}' (Reason={Reason}, Exception={ExceptionType}).")]
    private static partial void LogTemporaryDeadLetterSkipped(
        ILogger logger,
        string endpointName,
        DeadLetterReason reason,
        Guid messageId,
        string exceptionType);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DeadLetterCustomEndpointNotFoundFallback,
        EventName = "DeadLetterCustomEndpointNotFoundFallback",
        Level = LogLevel.Warning,
        Message = "Custom DeadLetterEndpoint '{CustomDeadLetterEndpoint}' ('{MissingEndpoint}') for endpoint '{EndpointName}' does not exist (Reason={Reason}); falling back to the endpoint's own DLQ (or skipping if DLQ-less).")]
    private static partial void LogCustomDeadLetterFallback(
        ILogger logger,
        string endpointName,
        string customDeadLetterEndpoint,
        DeadLetterReason reason,
        string missingEndpoint);
}
