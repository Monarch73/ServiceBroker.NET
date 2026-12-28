namespace ServiceBroker.Net.Management;

/// <summary>
/// Live snapshot of the entire Service Broker pipeline returned by <c>GET /api/v1/diagnostics/overview</c>
/// and rendered by the unauthenticated Monitoring WebUI (<c>FR-048</c>, <c>FR-049</c>, <c>ADR-012</c>).
/// </summary>
/// <param name="ServiceInstanceId">Unique identifier of the running broker service instance.</param>
/// <param name="SqlTarget">Sanitized SQL Server host and database target description.</param>
/// <param name="SchemaName">Configured SQL Server schema name hosting broker metadata and queues.</param>
/// <param name="GeneratedAtUtc">UTC timestamp when the snapshot was generated.</param>
/// <param name="HealthStatus">Aggregate broker health status string.</param>
/// <param name="ReadOnlyMode"><see langword="true"/> when mutating management operations are disabled.</param>
/// <param name="PayloadInspectionEnabled"><see langword="true"/> when payload inspection is enabled on the management API.</param>
/// <param name="AllowAdministrativeDialogCleanup"><see langword="true"/> when administrative stale dialog cleanup is enabled.</param>
/// <param name="ActiveGrpcStreams">Current number of active gRPC consumer streams.</param>
/// <param name="ActiveSqlWorkers">Current number of active SQL receive workers.</param>
/// <param name="RetryQueueDepth">Current message depth of the broker retry queue.</param>
/// <param name="BusQueueDepth">Current message depth of the internal bus queue.</param>
/// <param name="SchedulerQueueDepth">Current message depth of the scheduler timer queue.</param>
/// <param name="PendingScheduledMessageCount">Total pending one-shot scheduled messages.</param>
/// <param name="Endpoints">Per-endpoint diagnostic snapshots.</param>
/// <param name="Subscriptions">Registered event subscription rows.</param>
/// <param name="ConnectedClients">Currently connected gRPC client stream sessions.</param>
/// <param name="ConversationStates">Grouped SQL Service Broker conversation state counts.</param>
/// <param name="TransmissionQueueErrors">Active transmission queue error entries.</param>
/// <param name="ActiveRecurringScheduleCount">Total active (unpaused) recurring CRON schedules.</param>
/// <param name="TSqlInitiatorQueueDepth">Current message depth of the T-SQL native bridge initiator queue.</param>
/// <param name="AlternateEndpoint">Configured global alternate endpoint for unroutable publishes, if any.</param>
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
    IReadOnlyList<TransmissionQueueErrorDto> TransmissionQueueErrors,
    long ActiveRecurringScheduleCount = 0,
    long TSqlInitiatorQueueDepth = 0,
    string? AlternateEndpoint = null);
