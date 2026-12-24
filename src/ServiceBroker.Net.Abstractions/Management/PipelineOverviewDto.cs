namespace ServiceBroker.Net.Management;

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
    long SchedulerQueueDepth,
    long PendingScheduledMessageCount,
    IReadOnlyList<EndpointDiagnosticsDto> Endpoints,
    IReadOnlyList<SubscriptionDto> Subscriptions,
    IReadOnlyList<ConnectedClientStreamDto> ConnectedClients,
    IReadOnlyList<ConversationStateCountDto> ConversationStates,
    IReadOnlyList<TransmissionQueueErrorDto> TransmissionQueueErrors);
