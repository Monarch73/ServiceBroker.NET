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
        ListScheduledMessagesAsync(maxCount, payloadInspectionAuthorized: true, statusFilter: null, cancellationToken);

    /// <summary>
    /// Lists up to <paramref name="maxCount"/> scheduled messages ordered by scheduled enqueue time ascending,
    /// redacting payloads and sensitive headers unless both <see cref="ManagementOptions.EnablePayloadInspection"/>
    /// and <paramref name="payloadInspectionAuthorized"/> are <see langword="true"/>.
    /// </summary>
    public Task<ScheduledMessagesResponse> ListScheduledMessagesAsync(
        int? maxCount,
        bool payloadInspectionAuthorized,
        CancellationToken cancellationToken = default) =>
        ListScheduledMessagesAsync(maxCount, payloadInspectionAuthorized, statusFilter: null, cancellationToken);

    /// <summary>
    /// Lists up to <paramref name="maxCount"/> scheduled messages filtered by <paramref name="statusFilter"/>
    /// (<c>all</c>, <c>pending</c>, or <c>failed</c>). When <c>all</c> is requested, applies a fair quota so
    /// permanently failed rows cannot hide pending rows.
    /// </summary>
    public async Task<ScheduledMessagesResponse> ListScheduledMessagesAsync(
        int? maxCount,
        bool payloadInspectionAuthorized,
        string? statusFilter,
        CancellationToken cancellationToken = default)
    {
        bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;
        int requestedCount = maxCount ?? _options.DefaultScheduledPeekCount;
        int clampedMax = Math.Clamp(requestedCount, 1, _options.MaxScheduledPeekCount);
        string normalizedStatus = NormalizeStatusFilter(statusFilter);
        string schemaName = _topologyStateProvider.CurrentModel.SchemaName;

        IReadOnlyList<ScheduledMessageRecord> records = normalizedStatus switch
        {
            "pending" => await _store.ListPendingAsync(schemaName, clampedMax, cancellationToken).ConfigureAwait(false),
            "failed" => await _store.ListFailedAsync(schemaName, clampedMax, cancellationToken).ConfigureAwait(false),
            _ => await ListCombinedWithFairQuotaAsync(schemaName, clampedMax, cancellationToken).ConfigureAwait(false),
        };
        long totalPending = await _store
            .CountPendingAsync(schemaName, cancellationToken)
            .ConfigureAwait(false);
        long totalFailed = await _store
            .CountFailedAsync(schemaName, cancellationToken)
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
            Messages: items,
            TotalFailedCount: totalFailed);
    }

    /// <summary>
    /// Cancels a pending scheduled message or deletes a permanently failed scheduled message by its
    /// <paramref name="tokenId"/> string. Blocked when <see cref="ManagementOptions.ReadOnlyMode"/> is enabled.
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
        if (!cancelled)
        {
            string schemaName = _topologyStateProvider.CurrentModel.SchemaName;
            cancelled = await _store
                .DeleteFailedAsync(schemaName, parsedTokenId, cancellationToken)
                .ConfigureAwait(false);
        }

        return new CancelScheduledMessageResponse(parsedTokenId, cancelled);
    }

    private static string NormalizeStatusFilter(string? statusFilter)
    {
        if (string.IsNullOrWhiteSpace(statusFilter) || string.Equals(statusFilter.Trim(), "all", StringComparison.OrdinalIgnoreCase))
        {
            return "all";
        }

        string normalized = statusFilter.Trim().ToLowerInvariant();
        if (normalized is "pending" or "failed")
        {
            return normalized;
        }

        throw new ManagementOperationValidationException(
            $"Unsupported scheduled message status filter '{statusFilter}'. Allowed values are 'all', 'pending', or 'failed'.");
    }

    private async Task<IReadOnlyList<ScheduledMessageRecord>> ListCombinedWithFairQuotaAsync(
        string schemaName,
        int clampedMax,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<ScheduledMessageRecord> failedRecords = await _store
            .ListFailedAsync(schemaName, clampedMax, cancellationToken)
            .ConfigureAwait(false);
        IReadOnlyList<ScheduledMessageRecord> pendingRecords = await _store
            .ListPendingAsync(schemaName, clampedMax, cancellationToken)
            .ConfigureAwait(false);

        int maxFailed = clampedMax == 1 && failedRecords.Count > 0
            ? 1
            : Math.Min(failedRecords.Count, Math.Max(clampedMax - pendingRecords.Count, clampedMax / 2));
        int maxPending = Math.Min(pendingRecords.Count, clampedMax - maxFailed);

        var records = new List<ScheduledMessageRecord>(maxFailed + maxPending);
        for (int i = 0; i < maxFailed; i++)
        {
            records.Add(failedRecords[i]);
        }

        for (int i = 0; i < maxPending; i++)
        {
            records.Add(pendingRecords[i]);
        }

        return records;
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
