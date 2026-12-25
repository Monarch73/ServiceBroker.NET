using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Persistence;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Management REST API service backing <c>GET /api/v1/scheduled</c> and <c>DELETE /api/v1/scheduled/{tokenId}</c>.
/// Enforces <c>NFR-011</c> payload/header redaction and <see cref="ManagementOptions.ReadOnlyMode"/>.
/// </summary>
public sealed class ScheduledMessageManagementService
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IScheduledMessageStore _store;
    private readonly IScheduledMessageService _scheduledMessageService;
    private readonly IMessageSerializer _serializer;
    private readonly ManagementOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="ScheduledMessageManagementService"/> class.
    /// </summary>
    public ScheduledMessageManagementService(
        ITopologyStateProvider topologyStateProvider,
        IScheduledMessageStore store,
        IScheduledMessageService scheduledMessageService,
        IMessageSerializer serializer,
        IOptions<ManagementOptions>? options = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(scheduledMessageService);
        ArgumentNullException.ThrowIfNull(serializer);

        _topologyStateProvider = topologyStateProvider;
        _store = store;
        _scheduledMessageService = scheduledMessageService;
        _serializer = serializer;
        _options = options?.Value ?? new ManagementOptions();
    }

    /// <summary>
    /// Lists up to <paramref name="maxCount"/> pending scheduled messages ordered by scheduled enqueue time ascending,
    /// redacting payloads and sensitive headers unless <see cref="ManagementOptions.EnablePayloadInspection"/> is enabled.
    /// </summary>
    public Task<ScheduledMessagesResponse> ListScheduledMessagesAsync(
        int? maxCount = null,
        CancellationToken cancellationToken = default) =>
        ListScheduledMessagesAsync(maxCount, payloadInspectionAuthorized: true, cancellationToken);

    /// <summary>
    /// Lists up to <paramref name="maxCount"/> pending scheduled messages ordered by scheduled enqueue time ascending,
    /// redacting payloads and sensitive headers unless both <see cref="ManagementOptions.EnablePayloadInspection"/>
    /// and <paramref name="payloadInspectionAuthorized"/> are <see langword="true"/>.
    /// </summary>
    public async Task<ScheduledMessagesResponse> ListScheduledMessagesAsync(
        int? maxCount,
        bool payloadInspectionAuthorized,
        CancellationToken cancellationToken = default)
    {
        bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;
        int requestedCount = maxCount ?? _options.DefaultScheduledPeekCount;
        int clampedMax = Math.Clamp(requestedCount, 1, _options.MaxScheduledPeekCount);
        string schemaName = _topologyStateProvider.CurrentModel.SchemaName;

        IReadOnlyList<ScheduledMessageRecord> records = await _store
            .ListPendingAsync(schemaName, clampedMax, cancellationToken)
            .ConfigureAwait(false);
        long totalPending = await _store
            .CountPendingAsync(schemaName, cancellationToken)
            .ConfigureAwait(false);

        var items = new List<ScheduledMessageDto>(records.Count);
        foreach (ScheduledMessageRecord record in records)
        {
            MessageEnvelope? envelope = TryDeserializeEnvelope(record.EnvelopeJsonUtf8);
            IReadOnlyList<string> messageTypes = record.MessageTypes.Count > 0
                ? record.MessageTypes
                : envelope?.MessageTypes ?? [];
            string? primaryMessageType = envelope?.MessageType
                ?? (messageTypes.Count > 0 ? messageTypes[0] : null);

            items.Add(new ScheduledMessageDto(
                TokenId: record.TokenId,
                MessageId: envelope?.MessageId,
                OperationKind: record.OperationKind,
                TargetEndpoint: record.TargetEndpoint,
                PartitionKey: record.PartitionKey,
                PrimaryMessageType: primaryMessageType,
                MessageTypes: messageTypes,
                ScheduledEnqueueTimeUtc: record.ScheduledEnqueueTimeUtc,
                Status: record.Status,
                CreatedAtUtc: record.CreatedAtUtc,
                DispatchedAtUtc: record.DispatchedAtUtc,
                Headers: ManagementHeaderSanitizer.SanitizeHeadersForDto(envelope?.Headers, effectiveInspection),
                Payload: effectiveInspection ? envelope?.Payload : null,
                PayloadRedacted: !effectiveInspection));
        }

        return new ScheduledMessagesResponse(
            PayloadInspectionEnabled: effectiveInspection,
            Count: items.Count,
            TotalPendingCount: totalPending,
            Messages: items);
    }

    /// <summary>
    /// Cancels a pending scheduled message by its <paramref name="tokenId"/> string.
    /// Blocked when <see cref="ManagementOptions.ReadOnlyMode"/> is enabled.
    /// </summary>
    public async Task<CancelScheduledMessageResponse> CancelScheduledMessageAsync(
        string tokenId,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "Cancel scheduled message");

        if (!Guid.TryParse(tokenId, out Guid parsedTokenId) || parsedTokenId == Guid.Empty)
        {
            throw new ManagementOperationValidationException(
                $"Scheduled message tokenId '{tokenId}' must be a valid non-empty GUID.");
        }

        bool cancelled = await _scheduledMessageService
            .CancelAsync(parsedTokenId, cancellationToken)
            .ConfigureAwait(false);

        return new CancelScheduledMessageResponse(parsedTokenId, cancelled);
    }

    private MessageEnvelope? TryDeserializeEnvelope(ReadOnlyMemory<byte> envelopeJsonUtf8)
    {
        if (envelopeJsonUtf8.IsEmpty)
        {
            return null;
        }

        try
        {
            return _serializer.DeserializeEnvelope(envelopeJsonUtf8);
        }
        catch (Exception ex) when (ex is JsonException or MessageSerializationException)
        {
            return null;
        }
    }
}
