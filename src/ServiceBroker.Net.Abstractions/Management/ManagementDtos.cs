using System.Text.Json;
using System.Text.Json.Serialization;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>GET /api/v1/topology/script</c> (<c>FR-049</c>, <c>NFR-020</c>).
/// </summary>
public sealed record TopologyScriptResponse(
    string SchemaName,
    int SchemaVersion,
    string? GrantRole,
    string Script);

/// <summary>
/// Response returned by <c>POST /api/v1/topology/validate</c> (<c>FR-049</c>).
/// </summary>
public sealed record TopologyValidationReport(
    bool IsValid,
    string SqlTarget,
    string? DatabaseName,
    int? EngineEdition,
    int? SchemaVersion,
    IReadOnlyList<string> MissingObjects,
    IReadOnlyList<string> Errors);

/// <summary>
/// Live snapshot of the entire Service Broker pipeline returned by <c>GET /api/v1/diagnostics/overview</c>
/// and rendered by the unauthenticated Monitoring WebUI (<c>FR-048</c>, <c>FR-049</c>, <c>ADR-012</c>).
/// </summary>
public sealed record PipelineOverviewDto(
    string ServiceInstanceId,
    string SqlTarget,
    string SchemaName,
    DateTimeOffset GeneratedAtUtc,
    string HealthStatus,
    bool ReadOnlyMode,
    bool PayloadInspectionEnabled,
    bool AllowAdministrativeDialogCleanup,
    long ActiveGrpcStreams,
    long ActiveSqlWorkers,
    long RetryQueueDepth,
    long BusQueueDepth,
    IReadOnlyList<EndpointDiagnosticsDto> Endpoints,
    IReadOnlyList<SubscriptionDto> Subscriptions,
    IReadOnlyList<ConnectedClientStreamDto> ConnectedClients,
    IReadOnlyList<ConversationStateCountDto> ConversationStates,
    IReadOnlyList<TransmissionQueueErrorDto> TransmissionQueueErrors);

/// <summary>
/// Per-endpoint live queue, DLQ, and health diagnostics (<c>FR-048</c>, <c>FR-049</c>).
/// </summary>
public sealed record EndpointDiagnosticsDto(
    string EndpointName,
    string QueueName,
    string ServiceUri,
    string DeadLetterQueueName,
    string DeadLetterServiceUri,
    bool IsReceiveEnabled,
    bool IsFlaggedDisabled,
    long QueueDepth,
    long DeadLetterDepth,
    long ReceiveBatchCount);

/// <summary>
/// Metadata for a currently connected <c>ServiceBroker.Net.Client</c> bidirectional gRPC <c>ConsumeStream</c>.
/// </summary>
public sealed record ConnectedClientStreamDto(
    string StreamId,
    string ClientInstanceId,
    string ApplicationName,
    string EndpointName,
    int InitialCredits,
    int ReceiveBatchSize,
    DateTimeOffset ConnectedAtUtc);

/// <summary>
/// Row count grouped by <c>sys.conversation_endpoints.state</c> (<c>SO</c>, <c>CO</c>, <c>DI</c>, <c>DO</c>, <c>CD</c>, <c>ER</c>).
/// </summary>
public sealed record ConversationStateCountDto(string State, string StateDescription, long Count);

/// <summary>
/// Summary of an error entry in <c>sys.transmission_queue</c>.
/// </summary>
public sealed record TransmissionQueueErrorDto(
    Guid ConversationHandle,
    string ToServiceName,
    string MessageTypeName,
    DateTimeOffset EnqueueTimeUtc,
    string TransmissionStatus);

/// <summary>
/// Single dead-letter entry returned by <c>GET /api/v1/endpoints/{name}/dlq</c>.
/// <see cref="Payload"/> and <see cref="RawBodyBase64"/> are strictly <see langword="null"/> unless
/// <c>ManagementOptions.EnablePayloadInspection = true</c> (<c>NFR-011</c>, <c>ADR-012</c>).
/// </summary>
public sealed record DeadLetterSummaryDto(
    Guid QueueConversationHandle,
    long QueueMessageSequenceNumber,
    Guid? MessageId,
    string? MessageType,
    Guid? CorrelationId,
    DateTimeOffset DeadLetteredAtUtc,
    [property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason Reason,
    string OriginalEndpoint,
    string ExceptionType,
    string FaultMessage,
    int RetryAttempts,
    int RedeliveryAttempts,
    string HostName,
    IReadOnlyDictionary<string, string>? Headers,
    JsonElement? Payload,
    string? RawBodyBase64,
    bool PayloadRedacted);

/// <summary>
/// Paginated peek response returned by <c>GET /api/v1/endpoints/{name}/dlq</c>.
/// </summary>
public sealed record DeadLetterPeekResponse(
    string EndpointName,
    bool PayloadInspectionEnabled,
    int Count,
    IReadOnlyList<DeadLetterSummaryDto> Messages);

/// <summary>
/// Request payload for <c>POST /api/v1/endpoints/{name}/dlq/replay</c>.
/// </summary>
public sealed record DeadLetterReplayRequest(
    int MaxCount = 50,
    IReadOnlyList<Guid>? MessageIds = null);

/// <summary>
/// Result returned by <c>POST /api/v1/endpoints/{name}/dlq/replay</c>.
/// </summary>
public sealed record DeadLetterReplayResponse(
    string EndpointName,
    int ReplayedCount,
    int SkippedUnparseableCount,
    IReadOnlyList<Guid> ReplayedMessageIds);

/// <summary>
/// Request payload for <c>DELETE /api/v1/endpoints/{name}/dlq</c>.
/// </summary>
public sealed record DeadLetterPurgeRequest(
    bool Confirm = false,
    int MaxCount = 100);

/// <summary>
/// Result returned by <c>DELETE /api/v1/endpoints/{name}/dlq</c>.
/// </summary>
public sealed record DeadLetterPurgeResponse(
    string EndpointName,
    int PurgedCount);

/// <summary>
/// Row from durable <c>[sb].[Subscriptions]</c> registry (<c>FR-026</c>, <c>FR-049</c>).
/// </summary>
public sealed record SubscriptionDto(
    string MessageType,
    string SubscriberService,
    string EndpointName,
    DateTimeOffset RegisteredAtUtc,
    DateTimeOffset LastSeenAtUtc);

/// <summary>
/// Request payload for <c>DELETE /api/v1/subscriptions</c>.
/// </summary>
public sealed record DeleteSubscriptionRequest(
    string MessageType,
    string SubscriberService);

/// <summary>
/// Explicitly double-confirmed administrative request for <c>POST /api/v1/admin/cleanup-dialogs</c>
/// (<c>ADR-003</c>, <c>ADR-012</c>, <c>FR-049</c>).
/// </summary>
public sealed record CleanupDialogsRequest(
    bool ConfirmForce = false,
    int OlderThanMinutes = 0,
    int MaxDialogs = 100);

/// <summary>
/// Result returned by <c>POST /api/v1/admin/cleanup-dialogs</c>.
/// </summary>
public sealed record CleanupDialogsResponse(
    int CleanedUpCount,
    int OlderThanMinutes);
