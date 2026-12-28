using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Management REST API service backing <c>/api/v1/recurring</c> endpoints.
/// Enforces <c>NFR-011</c> payload/header redaction, <see cref="ManagementOptions.ReadOnlyMode"/>,
/// strict manual vs. gRPC origin isolation, and input validation.
/// </summary>
public sealed class RecurringScheduleManagementService
{
    private const int DefaultSchemaVersion = 1;

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IRecurringScheduleStore _store;
    private readonly IRecurringScheduleService _recurringScheduleService;
    private readonly IMessageSerializer _serializer;
    private readonly ManagementOptions _options;
    private readonly int _maxMessageSizeBytes;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="RecurringScheduleManagementService"/> class.
    /// </summary>
    public RecurringScheduleManagementService(
        ITopologyStateProvider topologyStateProvider,
        IRecurringScheduleStore store,
        IRecurringScheduleService recurringScheduleService,
        IMessageSerializer serializer,
        IOptions<ManagementOptions>? options = null,
        IOptions<SqlServerTransportOptions>? transportOptions = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(recurringScheduleService);
        ArgumentNullException.ThrowIfNull(serializer);

        _topologyStateProvider = topologyStateProvider;
        _store = store;
        _recurringScheduleService = recurringScheduleService;
        _serializer = serializer;
        _options = options?.Value ?? new ManagementOptions();
        _maxMessageSizeBytes = transportOptions?.Value.MaxMessageSizeBytes ?? SystemTextJsonMessageSerializer.DefaultMaxMessageSizeBytes;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Lists up to <paramref name="maxCount"/> recurring CRON schedules ordered by pause state and next fire timestamp ascending,
    /// redacting payloads and sensitive headers unless <see cref="ManagementOptions.EnablePayloadInspection"/> is enabled.
    /// </summary>
    public Task<RecurringSchedulesResponse> ListRecurringSchedulesAsync(
        int? maxCount = null,
        CancellationToken cancellationToken = default) =>
        ListRecurringSchedulesAsync(maxCount, payloadInspectionAuthorized: true, cancellationToken);

    /// <summary>
    /// Lists up to <paramref name="maxCount"/> recurring CRON schedules ordered by pause state and next fire timestamp ascending,
    /// redacting payloads and sensitive headers unless both <see cref="ManagementOptions.EnablePayloadInspection"/>
    /// and <paramref name="payloadInspectionAuthorized"/> are <see langword="true"/>.
    /// </summary>
    public async Task<RecurringSchedulesResponse> ListRecurringSchedulesAsync(
        int? maxCount,
        bool payloadInspectionAuthorized,
        CancellationToken cancellationToken = default)
    {
        bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;
        int requestedCount = maxCount ?? _options.DefaultRecurringPeekCount;
        int clampedMax = Math.Clamp(requestedCount, 1, _options.MaxRecurringPeekCount);
        string schemaName = _topologyStateProvider.CurrentModel.SchemaName;

        IReadOnlyList<RecurringScheduleRecord> records = await _store
            .ListAsync(schemaName, clampedMax, cancellationToken)
            .ConfigureAwait(false);
        RecurringScheduleCounts counts = await _store
            .GetCountsAsync(schemaName, cancellationToken)
            .ConfigureAwait(false);

        var items = new List<RecurringScheduleDto>(records.Count);
        foreach (RecurringScheduleRecord record in records)
        {
            items.Add(MapToDto(record, effectiveInspection));
        }

        return new RecurringSchedulesResponse(
            PayloadInspectionEnabled: effectiveInspection,
            Count: items.Count,
            TotalCount: counts.TotalCount,
            ActiveCount: counts.ActiveCount,
            PausedCount: counts.PausedCount,
            Schedules: items);
    }

    /// <summary>
    /// Creates a new <see cref="RecurringScheduleOrigin.Manual"/> recurring CRON schedule.
    /// Blocked when <see cref="ManagementOptions.ReadOnlyMode"/> is enabled.
    /// </summary>
    public async Task<RecurringScheduleDto> CreateManualRecurringScheduleAsync(
        CreateManualRecurringScheduleRequest request,
        bool payloadInspectionAuthorized,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "Create manual recurring schedule");

        if (request is null)
        {
            throw new ManagementOperationValidationException("Request body is required.");
        }

        string scheduleKey = ValidateScheduleKey(request.ScheduleKey);
        (CronExpression cron, string timeZoneId) = ValidateCronAndTimeZone(request.CronExpression, request.TimeZoneId);
        ValidatePolicyAndTtl(request.MisfirePolicy, request.TimeToLiveMs);
        (string? validatedEndpoint, string primaryMessageType, IReadOnlyList<string> resolvedMessageTypes) =
            ValidateOperationAndTarget(
                request.OperationKind,
                request.TargetEndpoint,
                request.MessageType,
                request.MessageTypes,
                requireMessageTypeForSend: true);
        Dictionary<string, string> headers = ValidateAndNormalizeHeaders(request.Headers);
        bool hasRoutingKeyUpdate = request.RoutingKey is not null;
        string? routingKey = hasRoutingKeyUpdate
            ? ValidateOptionalRoutingKey(request.RoutingKey)
            : null;
        ValidateNonNullPayload(request.Payload, "Payload is required and cannot be null.");

        string? partitionKey = NormalizeOptionalString(request.PartitionKey);
        headers[ServiceBrokerHeaders.MessageKind] = request.OperationKind == ScheduledMessageOperationKind.Send
            ? ServiceBrokerHeaders.MessageKinds.Command
            : ServiceBrokerHeaders.MessageKinds.Event;
        if (partitionKey is not null)
        {
            headers[ServiceBrokerHeaders.PartitionKey] = partitionKey;
        }

        if (routingKey is not null)
        {
            headers[ServiceBrokerHeaders.RoutingKey] = routingKey;
        }

        string? destinationService = request.OperationKind == ScheduledMessageOperationKind.Send && validatedEndpoint is not null
            ? _topologyStateProvider.ResolveTargetServiceUri(validatedEndpoint)
            : null;

        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        Guid messageId = Guid.CreateVersion7();
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = messageId,
            MessageType = primaryMessageType,
            MessageTypes = resolvedMessageTypes,
            SchemaVersion = DefaultSchemaVersion,
            CorrelationId = messageId,
            SentAt = nowUtc,
            SourceService = _topologyStateProvider.CurrentModel.BusInitiatorServiceUri,
            DestinationService = destinationService,
            ContentType = _serializer.ContentType,
            Headers = headers,
            Payload = request.Payload.Clone(),
            RoutingKey = routingKey,
        };

        ReadOnlyMemory<byte> envelopeBytes = SerializeAndValidateSize(envelope);
        var command = new UpsertRecurringScheduleCommand(
            ScheduleKey: scheduleKey,
            CronExpression: cron.RawExpression,
            TimeZoneId: timeZoneId,
            MisfirePolicy: request.MisfirePolicy,
            OperationKind: request.OperationKind,
            EndpointName: validatedEndpoint,
            PartitionKey: partitionKey,
            MessageTypes: request.OperationKind == ScheduledMessageOperationKind.Publish ? resolvedMessageTypes : [],
            EnvelopeJsonUtf8: envelopeBytes,
            TimeToLiveMs: request.TimeToLiveMs,
            Origin: RecurringScheduleOrigin.Manual);

        try
        {
            RecurringScheduleRecord created = await _recurringScheduleService
                .CreateManualAsync(command, cancellationToken)
                .ConfigureAwait(false);
            bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;
            return MapToDto(created, effectiveInspection);
        }
        catch (RecurringScheduleAlreadyExistsException ex)
        {
            throw new ManagementOperationConflictException(ex.Message);
        }
        catch (Exception ex) when (ex is ServiceBrokerConfigurationException or MessageTooLargeException or MessageSerializationException)
        {
            throw new ManagementOperationValidationException(ex.Message);
        }
    }

    /// <summary>
    /// Updates an existing <see cref="RecurringScheduleOrigin.Manual"/> recurring CRON schedule.
    /// Omitted or <see langword="null"/> <see cref="UpdateManualRecurringScheduleRequest.Payload"/> and
    /// <see cref="UpdateManualRecurringScheduleRequest.Headers"/> preserve stored values verbatim.
    /// Returns <see langword="null"/> when the schedule does not exist.
    /// </summary>
    public async Task<RecurringScheduleDto?> UpdateManualRecurringScheduleAsync(
        string scheduleKey,
        UpdateManualRecurringScheduleRequest request,
        bool payloadInspectionAuthorized,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "Update manual recurring schedule");

        string validKey = ValidateScheduleKey(scheduleKey);
        if (request is null)
        {
            throw new ManagementOperationValidationException("Request body is required.");
        }

        (CronExpression cron, string timeZoneId) = ValidateCronAndTimeZone(request.CronExpression, request.TimeZoneId);
        ValidatePolicyAndTtl(request.MisfirePolicy, request.TimeToLiveMs);
        (string? validatedEndpoint, string primaryMessageType, IReadOnlyList<string> resolvedMessageTypes) =
            ValidateOperationAndTarget(
                request.OperationKind,
                request.TargetEndpoint,
                request.MessageType,
                request.MessageTypes,
                requireMessageTypeForSend: false);

        bool hasHeadersUpdate = request.Headers is not null;
        Dictionary<string, string>? validatedHeaders = hasHeadersUpdate
            ? ValidateAndNormalizeHeaders(request.Headers)
            : null;
        bool hasRoutingKeyUpdate = request.RoutingKey is not null;
        string? routingKey = hasRoutingKeyUpdate
            ? ValidateOptionalRoutingKey(request.RoutingKey)
            : null;

        bool hasPayloadUpdate = request.Payload.HasValue;
        JsonElement? validatedPayload = null;
        if (hasPayloadUpdate)
        {
            ValidateNonNullPayload(request.Payload!.Value, "Payload cannot be null or undefined when provided.");
            validatedPayload = request.Payload.Value.Clone();
        }

        var command = new UpdateManualRecurringScheduleCommand(
            ScheduleKey: validKey,
            CronExpression: cron.RawExpression,
            TimeZoneId: timeZoneId,
            MisfirePolicy: request.MisfirePolicy,
            OperationKind: request.OperationKind,
            EndpointName: validatedEndpoint,
            PartitionKey: NormalizeOptionalString(request.PartitionKey),
            MessageType: string.IsNullOrWhiteSpace(primaryMessageType) ? null : primaryMessageType,
            MessageTypes: resolvedMessageTypes,
            TimeToLiveMs: request.TimeToLiveMs,
            HasPayloadUpdate: hasPayloadUpdate,
            Payload: validatedPayload,
            HasHeadersUpdate: hasHeadersUpdate,
            Headers: validatedHeaders,
            RoutingKey: routingKey,
            HasRoutingKeyUpdate: hasRoutingKeyUpdate);

        try
        {
            RecurringScheduleRecord? updated = await _recurringScheduleService
                .UpdateManualAsync(command, cancellationToken)
                .ConfigureAwait(false);
            if (updated is null)
            {
                return null;
            }

            bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;
            return MapToDto(updated, effectiveInspection);
        }
        catch (RecurringScheduleOriginConflictException ex)
        {
            throw new ManagementOperationForbiddenException(ex.Message);
        }
        catch (Exception ex) when (ex is ServiceBrokerConfigurationException or MessageTooLargeException or MessageSerializationException)
        {
            throw new ManagementOperationValidationException(ex.Message);
        }
    }

    /// <summary>
    /// Pauses a recurring CRON schedule (either origin).
    /// Blocked when <see cref="ManagementOptions.ReadOnlyMode"/> is enabled.
    /// </summary>
    public async Task<RecurringScheduleActionOutcome> PauseRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "Pause recurring schedule");
        string validKey = ValidateScheduleKey(scheduleKey);
        return await _recurringScheduleService.PauseAsync(validKey, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Resumes a paused recurring CRON schedule (either origin).
    /// Blocked when <see cref="ManagementOptions.ReadOnlyMode"/> is enabled.
    /// </summary>
    public async Task<RecurringScheduleActionOutcome> ResumeRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "Resume recurring schedule");
        string validKey = ValidateScheduleKey(scheduleKey);
        return await _recurringScheduleService.ResumeAsync(validKey, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Immediately triggers a single firing of a recurring CRON schedule (active or paused, either origin).
    /// Blocked when <see cref="ManagementOptions.ReadOnlyMode"/> is enabled.
    /// </summary>
    public async Task<RecurringScheduleTriggerOutcome> TriggerRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "Trigger recurring schedule");
        string validKey = ValidateScheduleKey(scheduleKey);
        return await _recurringScheduleService.TriggerNowAsync(validKey, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes a recurring CRON schedule (either origin).
    /// Blocked when <see cref="ManagementOptions.ReadOnlyMode"/> is enabled.
    /// </summary>
    public async Task<bool> DeleteRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "Delete recurring schedule");
        string validKey = ValidateScheduleKey(scheduleKey);
        return await _recurringScheduleService.DeleteAsync(validKey, cancellationToken).ConfigureAwait(false);
    }

    private static string ValidateScheduleKey(string? scheduleKey)
    {
        if (!RecurringScheduleKeyValidator.IsValid(scheduleKey))
        {
            throw new ManagementOperationValidationException(
                $"Recurring schedule key '{scheduleKey}' is invalid. Keys must start with an ASCII letter or digit and contain only ASCII letters, digits, '.', '_', ':', or '-' (max {RecurringScheduleKeyValidator.MaxScheduleKeyLength} chars).");
        }

        return scheduleKey!;
    }

    private static (CronExpression Cron, string TimeZoneId) ValidateCronAndTimeZone(
        string? cronExpression,
        string? timeZoneId)
    {
        if (string.IsNullOrWhiteSpace(cronExpression))
        {
            throw new ManagementOperationValidationException("CRON expression is required.");
        }

        CronExpression cron;
        try
        {
            cron = CronExpression.Parse(cronExpression);
        }
        catch (Exception ex) when (ex is FormatException or ArgumentException or ServiceBrokerConfigurationException)
        {
            throw new ManagementOperationValidationException($"Invalid CRON expression '{cronExpression}': {ex.Message}");
        }

        string normalizedTimeZone = string.IsNullOrWhiteSpace(timeZoneId)
            ? RecurringScheduleOptions.DefaultTimeZoneId
            : timeZoneId.Trim();

        try
        {
            _ = CronExpression.ResolveTimeZone(normalizedTimeZone);
        }
        catch (Exception ex) when (ex is ServiceBrokerConfigurationException or TimeZoneNotFoundException or InvalidTimeZoneException)
        {
            throw new ManagementOperationValidationException($"Invalid timezone identifier '{normalizedTimeZone}': {ex.Message}");
        }

        return (cron, normalizedTimeZone);
    }

    private static void ValidatePolicyAndTtl(RecurringMisfirePolicy misfirePolicy, long? timeToLiveMs)
    {
        if (!Enum.IsDefined(misfirePolicy))
        {
            throw new ManagementOperationValidationException($"Unsupported MisfirePolicy value '{misfirePolicy}'.");
        }

        if (timeToLiveMs is <= 0)
        {
            throw new ManagementOperationValidationException("TimeToLiveMs must be greater than 0 when specified.");
        }
    }

    private static (string? EndpointName, string PrimaryMessageType, IReadOnlyList<string> MessageTypes) ValidateOperationAndTarget(
        ScheduledMessageOperationKind operationKind,
        string? targetEndpoint,
        string? messageType,
        IReadOnlyList<string>? messageTypes,
        bool requireMessageTypeForSend)
    {
        var normalizedTypes = new List<string>();
        var seenTypes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        if (!string.IsNullOrWhiteSpace(messageType))
        {
            string trimmedPrimary = messageType.Trim();
            ValidateMessageTypeUrn(trimmedPrimary);
            normalizedTypes.Add(trimmedPrimary);
            seenTypes.Add(trimmedPrimary);
        }

        if (messageTypes is not null)
        {
            foreach (string rawType in messageTypes)
            {
                if (string.IsNullOrWhiteSpace(rawType))
                {
                    continue;
                }

                string trimmedType = rawType.Trim();
                ValidateMessageTypeUrn(trimmedType);
                if (seenTypes.Add(trimmedType))
                {
                    normalizedTypes.Add(trimmedType);
                }
            }
        }

        string primary = normalizedTypes.Count > 0 ? normalizedTypes[0] : string.Empty;

        switch (operationKind)
        {
            case ScheduledMessageOperationKind.Send:
                string validEndpoint;
                try
                {
                    validEndpoint = SqlIdentifierValidator.ValidateEndpointName(targetEndpoint);
                }
                catch (ServiceBrokerConfigurationException ex)
                {
                    throw new ManagementOperationValidationException(ex.Message);
                }

                if (requireMessageTypeForSend && string.IsNullOrEmpty(primary))
                {
                    throw new ManagementOperationValidationException("MessageType is required.");
                }

                return (validEndpoint, primary, normalizedTypes);

            case ScheduledMessageOperationKind.Publish:
                if (normalizedTypes.Count == 0)
                {
                    throw new ManagementOperationValidationException("Recurring publish requires at least one non-empty MessageType or MessageTypes entry.");
                }

                return (null, primary, normalizedTypes);

            default:
                throw new ManagementOperationValidationException($"Unsupported OperationKind value '{operationKind}'.");
        }
    }

    private static void ValidateMessageTypeUrn(string urn)
    {
        try
        {
            DefaultMessageTypeNameFormatter.ValidateUrn(urn, requireCanonicalMessageFormat: false);
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new ManagementOperationValidationException(ex.Message);
        }
    }

    private static Dictionary<string, string> ValidateAndNormalizeHeaders(IReadOnlyDictionary<string, string>? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (headers is null)
        {
            return result;
        }

        foreach (KeyValuePair<string, string> entry in headers)
        {
            if (string.IsNullOrWhiteSpace(entry.Key))
            {
                throw new ManagementOperationValidationException("Header keys cannot be empty or whitespace.");
            }

            string key = entry.Key.Trim();
            if (key.StartsWith(ServiceBrokerHeaders.ReservedPrefix, StringComparison.OrdinalIgnoreCase))
            {
                throw new ManagementOperationValidationException(
                    $"Header key '{key}' uses reserved prefix '{ServiceBrokerHeaders.ReservedPrefix}' and is not allowed.");
            }

            if (entry.Value is null)
            {
                throw new ManagementOperationValidationException($"Header value for key '{key}' cannot be null.");
            }

            result[key] = entry.Value;
        }

        return result;
    }

    private static void ValidateNonNullPayload(JsonElement payload, string errorMessage)
    {
        if (payload.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            throw new ManagementOperationValidationException(errorMessage);
        }
    }

    private static string? ValidateOptionalRoutingKey(string? routingKey)
    {
        try
        {
            return RoutingKeyValidator.ValidateOptionalRoutingKey(routingKey);
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new ManagementOperationValidationException(ex.Message);
        }
    }

    private static string? NormalizeOptionalString(string? value) =>
        string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    private ReadOnlyMemory<byte> SerializeAndValidateSize(MessageEnvelope envelope)
    {
        ReadOnlyMemory<byte> serialized;
        try
        {
            serialized = _serializer.SerializeEnvelope(envelope);
        }
        catch (Exception ex) when (ex is MessageTooLargeException or MessageSerializationException)
        {
            throw new ManagementOperationValidationException(ex.Message);
        }

        if (serialized.Length > _maxMessageSizeBytes)
        {
            throw new ManagementOperationValidationException(
                $"Serialized recurring schedule envelope size ({serialized.Length} bytes) exceeds MaxMessageSizeBytes ({_maxMessageSizeBytes} bytes).");
        }

        return serialized;
    }

    private RecurringScheduleDto MapToDto(RecurringScheduleRecord record, bool effectiveInspection)
    {
        MessageEnvelope? envelope = TryDeserializeEnvelope(record.EnvelopeJsonUtf8);
        IReadOnlyList<string> messageTypes = record.MessageTypes.Count > 0
            ? record.MessageTypes
            : envelope?.MessageTypes ?? [];
        string? primaryMessageType = envelope?.MessageType
            ?? (messageTypes.Count > 0 ? messageTypes[0] : null);

        return new RecurringScheduleDto(
            ScheduleKey: record.ScheduleKey,
            Origin: record.Origin,
            CronExpression: record.CronExpression,
            TimeZoneId: record.TimeZoneId,
            MisfirePolicy: record.MisfirePolicy,
            OperationKind: record.OperationKind,
            TargetEndpoint: record.TargetEndpoint,
            PartitionKey: record.PartitionKey,
            PrimaryMessageType: primaryMessageType,
            MessageTypes: messageTypes,
            TimeToLiveMs: record.TimeToLiveMs,
            IsPaused: record.IsPaused,
            NextFireTimeUtc: record.NextFireTimeUtc,
            LastFireTimeUtc: record.LastFireTimeUtc,
            TotalFireCount: record.TotalFireCount,
            CreatedAtUtc: record.CreatedAtUtc,
            UpdatedAtUtc: record.UpdatedAtUtc,
            Headers: ManagementHeaderSanitizer.SanitizeHeadersForDto(envelope?.Headers, effectiveInspection),
            Payload: effectiveInspection ? envelope?.Payload : null,
            PayloadRedacted: !effectiveInspection,
            RoutingKey: SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(null, envelope));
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
