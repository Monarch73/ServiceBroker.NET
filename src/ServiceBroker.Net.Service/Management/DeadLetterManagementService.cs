using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Dead-letter queue inspection, transactional replay, and purged-removal service
/// (<c>FR-049</c>, <c>NFR-011</c>, <c>ADR-012</c>).
/// </summary>
public sealed class DeadLetterManagementService
{
    private const int ReplayScanMultiplier = 4;
    private const int MaxReplayScanCount = 2_000;
    private const int DeadLetterPurgeBatchSize = 64;

    private static readonly string[] FaultHeadersToStripOnReplay =
    [
        ServiceBrokerHeaders.FaultExceptionType,
        ServiceBrokerHeaders.FaultMessage,
        ServiceBrokerHeaders.FaultStackTrace,
        ServiceBrokerHeaders.FaultTimestamp,
        ServiceBrokerHeaders.FaultHost,
        ServiceBrokerHeaders.RetryCount,
    ];

    private static readonly HashSet<string> SensitiveHeaderExactNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
        "api-key",
        "x-auth-token",
        "x-access-token",
        ServiceBrokerHeaders.FaultStackTrace,
    };

    private static readonly string[] SensitiveHeaderSubstrings =
    [
        "secret",
        "password",
        "token",
    ];

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly DeadLetterRouter _deadLetterRouter;
    private readonly IMessageSerializer _serializer;
    private readonly ManagementOptions _options;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="DeadLetterManagementService"/> class.
    /// </summary>
    public DeadLetterManagementService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        ISqlConnectionFactory connectionFactory,
        IServiceBrokerTransport transport,
        ServiceBrokerSystemMessageHandler systemHandler,
        DeadLetterRouter deadLetterRouter,
        IMessageSerializer serializer,
        IOptions<ManagementOptions>? options = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        ArgumentNullException.ThrowIfNull(serializer);

        _topologyStateProvider = topologyStateProvider;
        _dispatcher = dispatcher;
        _connectionFactory = connectionFactory;
        _transport = transport;
        _systemHandler = systemHandler;
        _deadLetterRouter = deadLetterRouter;
        _serializer = serializer;
        _options = options?.Value ?? new ManagementOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Non-destructively peeks up to <paramref name="maxCount"/> messages from the endpoint's native DLQ queue
    /// (<c>[sb].[q_{endpoint}_dlq]</c>), strictly redacting raw payloads unless <see cref="ManagementOptions.EnablePayloadInspection"/> is enabled
    /// (<c>FR-049</c>, <c>NFR-011</c>, <c>ADR-012</c>).
    /// </summary>
    public async Task<DeadLetterPeekResponse> PeekDeadLettersAsync(
        string endpointName,
        int? maxCount = null,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        int requestedCount = maxCount ?? _options.DefaultDeadLetterPeekCount;
        int clampedMax = Math.Clamp(requestedCount, 1, _options.MaxDeadLetterPeekCount);
        string dlqQueueName = TopologyModel.FormatEndpointDeadLetterQueueName(validEndpoint);
        TopologyModel model = _topologyStateProvider.CurrentModel;
        string qualifiedDlq = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, dlqQueueName);

        var items = new List<DeadLetterSummaryDto>();

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"""
             SELECT TOP (@maxCount)
                 conversation_handle,
                 message_sequence_number,
                 message_type_name,
                 message_body
             FROM {qualifiedDlq}
             WHERE message_type_name = @dlqMessageType
             ORDER BY queuing_order ASC;
             """,
            connection);
        cmd.Parameters.Add(new SqlParameter("@maxCount", SqlDbType.Int) { Value = clampedMax });
        cmd.Parameters.Add(new SqlParameter("@dlqMessageType", SqlDbType.NVarChar, 256)
        {
            Value = model.DlqMessageTypeUri,
        });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            Guid handle = reader.GetGuid(0);
            long seq = reader.GetInt64(1);
            string msgTypeName = reader.GetString(2);
            byte[] body = reader.IsDBNull(3) ? [] : reader.GetFieldValue<byte[]>(3);

            if (!string.Equals(msgTypeName, model.DlqMessageTypeUri, StringComparison.Ordinal))
            {
                continue;
            }

            items.Add(MapDeadLetterToSummaryDto(handle, seq, body, _options.EnablePayloadInspection, validEndpoint, _timeProvider));
        }

        return new DeadLetterPeekResponse(
            EndpointName: validEndpoint,
            PayloadInspectionEnabled: _options.EnablePayloadInspection,
            Count: items.Count,
            Messages: items);
    }

    /// <summary>
    /// Transactionally replays valid dead-letter messages from <c>[sb].[q_{endpoint}_dlq]</c> back to the endpoint's primary service
    /// inside a single SQL transaction, stripping fault headers and preserving corrupt or unselected messages (<c>FR-049</c>, <c>SPEC-08</c> §5).
    /// </summary>
    public async Task<DeadLetterReplayResponse> ReplayDeadLettersAsync(
        string endpointName,
        DeadLetterReplayRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "DLQ replay");

        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        request ??= new DeadLetterReplayRequest();
        int clampedMax = Math.Clamp(request.MaxCount, 1, _options.MaxDeadLetterReplayCount);
        HashSet<Guid>? filterIds = request.MessageIds is { Count: > 0 } ? [.. request.MessageIds] : null;

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        TopologyModel model = _topologyStateProvider.CurrentModel;
        EndpointTopologyModel endpointModel = TopologyModel.BuildEndpointModel(
            model.ServicePrefix,
            validEndpoint,
            enableNativePoisonMessageHandling: true);
        string dlqQueueName = endpointModel.DeadLetterQueueName;
        string targetServiceUri = endpointModel.ServiceUri;

        var replayedIds = new List<Guid>();
        int skippedUnparseable = 0;
        var preservedRawBodies = new List<ReadOnlyMemory<byte>>();
        DateTimeOffset now = _timeProvider.GetUtcNow();

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);
        SqlBrokerTransactionContext txContext = SqlBrokerTransactionContext.Wrap(connection, transaction);

        int scanned = 0;
        int maxScan = Math.Min(clampedMax * ReplayScanMultiplier, MaxReplayScanCount);

        while (replayedIds.Count < clampedMax && scanned < maxScan)
        {
            IReadOnlyList<ReceivedBrokerMessage> batch = await _transport.ReceiveBatchAsync(
                txContext,
                model.SchemaName,
                dlqQueueName,
                batchSize: 1,
                waitTimeoutMs: 0,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            if (batch.Count == 0)
            {
                break;
            }

            scanned++;
            ReceivedBrokerMessage raw = batch[0];

            if (await _systemHandler.TryHandleAsync(txContext, raw, cancellationToken: cancellationToken)
                .ConfigureAwait(false))
            {
                continue;
            }

            DeadLetterEnvelope? dlqEnvelope = TryDeserializeDlq(raw.MessageBody);
            if (dlqEnvelope?.OriginalEnvelope is null)
            {
                skippedUnparseable++;
                preservedRawBodies.Add(raw.MessageBody);
                continue;
            }

            if (filterIds is not null && !filterIds.Contains(dlqEnvelope.OriginalEnvelope.MessageId))
            {
                preservedRawBodies.Add(raw.MessageBody);
                continue;
            }

            MessageEnvelope cleanEnvelope = PrepareReplayedEnvelope(dlqEnvelope.OriginalEnvelope, now);
            ReadOnlyMemory<byte> replayedBytes = _serializer.SerializeEnvelope(cleanEnvelope);
            cleanEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.PartitionKey, out string? partitionKey);

            await _dispatcher.SendOnTransactionAsync(
                txContext,
                targetServiceUri,
                replayedBytes,
                partitionKey,
                cancellationToken).ConfigureAwait(false);

            replayedIds.Add(cleanEnvelope.MessageId);
        }

        // Preserve any corrupt or non-selected entries verbatim back onto the DLQ atomically on the same transaction
        foreach (ReadOnlyMemory<byte> rawBody in preservedRawBodies)
        {
            await _deadLetterRouter.RequeueRawDeadLetterAsync(
                model,
                endpointModel,
                txContext,
                rawBody,
                cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

        return new DeadLetterReplayResponse(
            EndpointName: validEndpoint,
            ReplayedCount: replayedIds.Count,
            SkippedUnparseableCount: skippedUnparseable,
            ReplayedMessageIds: replayedIds);
    }

    /// <summary>
    /// Transactionally purges messages from <c>[sb].[q_{endpoint}_dlq]</c> (<c>FR-049</c>).
    /// Requires explicit confirmation (<c>Confirm = true</c>) and <c>ReadOnlyMode = false</c>.
    /// </summary>
    public async Task<DeadLetterPurgeResponse> PurgeDeadLettersAsync(
        string endpointName,
        DeadLetterPurgeRequest? request,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "DLQ purge");

        if (request is null || !request.Confirm)
        {
            throw new ManagementOperationValidationException("DLQ purge requires explicit confirmation (confirm = true).");
        }

        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        int clampedMax = Math.Clamp(request.MaxCount, 1, _options.MaxDeadLetterPurgeCount);
        string dlqQueueName = TopologyModel.FormatEndpointDeadLetterQueueName(validEndpoint);
        TopologyModel model = _topologyStateProvider.CurrentModel;

        int purged = 0;

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);
        SqlBrokerTransactionContext txContext = SqlBrokerTransactionContext.Wrap(connection, transaction);

        while (purged < clampedMax)
        {
            int take = Math.Min(DeadLetterPurgeBatchSize, clampedMax - purged);
            IReadOnlyList<ReceivedBrokerMessage> batch = await _transport.ReceiveBatchAsync(
                txContext,
                model.SchemaName,
                dlqQueueName,
                batchSize: take,
                waitTimeoutMs: 0,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            if (batch.Count == 0)
            {
                break;
            }

            foreach (ReceivedBrokerMessage msg in batch)
            {
                if (!await _systemHandler.TryHandleAsync(txContext, msg, cancellationToken: cancellationToken)
                    .ConfigureAwait(false))
                {
                    purged++;
                }
            }
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new DeadLetterPurgeResponse(validEndpoint, purged);
    }

    /// <summary>
    /// Maps raw DLQ bytes to <see cref="DeadLetterSummaryDto"/>, enforcing <c>NFR-011</c> payload redaction when
    /// <paramref name="includePayload"/> is <see langword="false"/>.
    /// </summary>
    internal static DeadLetterSummaryDto MapDeadLetterToSummaryDto(
        Guid handle,
        long sequenceNumber,
        byte[] body,
        bool includePayload,
        string fallbackEndpoint,
        TimeProvider? timeProvider = null)
    {
        DeadLetterEnvelope? parsed = TryDeserializeDlq(body);
        if (parsed is null)
        {
            return new DeadLetterSummaryDto(
                QueueConversationHandle: handle,
                QueueMessageSequenceNumber: sequenceNumber,
                MessageId: null,
                MessageType: null,
                CorrelationId: null,
                DeadLetteredAtUtc: (timeProvider ?? TimeProvider.System).GetUtcNow(),
                Reason: DeadLetterReason.DeserializationFailed,
                OriginalEndpoint: fallbackEndpoint,
                ExceptionType: typeof(MessageSerializationException).FullName!,
                FaultMessage: "Dead-letter entry could not be deserialized as a canonical DeadLetterEnvelope.",
                RetryAttempts: 0,
                RedeliveryAttempts: 0,
                HostName: string.Empty,
                Headers: null,
                Payload: null,
                RawBodyBase64: includePayload && body.Length > 0 ? Convert.ToBase64String(body) : null,
                PayloadRedacted: !includePayload);
        }

        return new DeadLetterSummaryDto(
            QueueConversationHandle: handle,
            QueueMessageSequenceNumber: sequenceNumber,
            MessageId: parsed.OriginalEnvelope?.MessageId,
            MessageType: parsed.OriginalEnvelope?.MessageType,
            CorrelationId: parsed.OriginalEnvelope?.CorrelationId,
            DeadLetteredAtUtc: parsed.DeadLetteredAt,
            Reason: parsed.Reason,
            OriginalEndpoint: parsed.OriginalEndpoint,
            ExceptionType: parsed.Fault.ExceptionType,
            FaultMessage: SensitiveDataRedactor.ScrubSecrets(parsed.Fault.Message),
            RetryAttempts: parsed.Fault.RetryAttempts,
            RedeliveryAttempts: parsed.Fault.RedeliveryAttempts,
            HostName: parsed.Fault.HostName,
            Headers: SanitizeHeadersForDto(parsed.OriginalEnvelope?.Headers, includePayload),
            Payload: includePayload ? parsed.OriginalEnvelope?.Payload : null,
            RawBodyBase64: includePayload ? parsed.RawBodyBase64 : null,
            PayloadRedacted: !includePayload);
    }

    private static IReadOnlyDictionary<string, string>? SanitizeHeadersForDto(
        IReadOnlyDictionary<string, string>? headers,
        bool includePayload)
    {
        if (headers is null || headers.Count == 0)
        {
            return headers;
        }

        var sanitized = new Dictionary<string, string>(headers.Count, StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, string> kvp in headers)
        {
            sanitized[kvp.Key] = !includePayload && IsSensitiveHeaderKey(kvp.Key)
                ? SensitiveDataRedactor.RedactedPlaceholder
                : SensitiveDataRedactor.ScrubSecrets(kvp.Value);
        }

        return sanitized;
    }

    private static bool IsSensitiveHeaderKey(string key) =>
        SensitiveHeaderExactNames.Contains(key)
        || SensitiveHeaderSubstrings.Any(s => key.Contains(s, StringComparison.OrdinalIgnoreCase));

    private static MessageEnvelope PrepareReplayedEnvelope(MessageEnvelope original, DateTimeOffset replayedAtUtc)
    {
        var headers = new Dictionary<string, string>(original.Headers, StringComparer.OrdinalIgnoreCase);
        foreach (string faultHeader in FaultHeadersToStripOnReplay)
        {
            headers.Remove(faultHeader);
        }

        if (!headers.ContainsKey(ServiceBrokerHeaders.OriginalMessageId))
        {
            headers[ServiceBrokerHeaders.OriginalMessageId] = original.MessageId.ToString("D");
        }

        headers[ServiceBrokerHeaders.RedeliveryCount] = "0";
        headers[ServiceBrokerHeaders.ReplayedAt] = replayedAtUtc.ToString("O", CultureInfo.InvariantCulture);

        return original with { Headers = headers };
    }

    private static DeadLetterEnvelope? TryDeserializeDlq(ReadOnlyMemory<byte> body)
    {
        if (body.IsEmpty)
        {
            return null;
        }

        try
        {
            return DeadLetterRouter.DeserializeDeadLetterEnvelope(body);
        }
        catch (Exception ex) when (ex is JsonException or MessageSerializationException)
        {
            return null;
        }
    }
}
