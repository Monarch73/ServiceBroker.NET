namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Configuration options for <c>ServiceBroker.Net.Service</c>'s unauthenticated Monitoring WebUI
/// and Management REST/OpenAPI API (<c>FR-048</c>, <c>FR-049</c>, <c>NFR-011</c>, <c>ADR-012</c>).
/// </summary>
public sealed class ManagementOptions
{
    /// <summary>
    /// Gets or sets whether the embedded unauthenticated Monitoring &amp; Operations WebUI is served at <c>/</c>
    /// (default <see langword="true"/>).
    /// </summary>
    public bool EnableWebUi { get; set; } = true;

    /// <summary>
    /// Gets or sets whether the OpenAPI document is exposed at <c>/openapi/v1.json</c> (default <see langword="true"/>).
    /// </summary>
    public bool EnableOpenApi { get; set; } = true;

    /// <summary>
    /// Gets or sets whether all mutating Management API / WebUI operations (DLQ replay/purge, subscription deletion,
    /// administrative cleanup) are blocked with HTTP <c>403 Forbidden</c> while keeping live monitoring active (default <see langword="false"/>).
    /// </summary>
    public bool ReadOnlyMode { get; set; }

    /// <summary>
    /// Gets or sets whether raw JSON message payloads and corrupt Base64 bodies may be returned by DLQ peek endpoints
    /// and the WebUI. Strictly defaults to <see langword="false"/> (<c>NFR-011</c>, <c>ADR-012</c>).
    /// Enabling outside <c>Development</c> emits a startup <c>Warning</c>.
    /// </summary>
    public bool EnablePayloadInspection { get; set; }

    /// <summary>
    /// Gets or sets whether the explicitly double-confirmed administrative <c>POST /api/v1/admin/cleanup-dialogs</c>
    /// endpoint (the sole location permitted to execute <c>END CONVERSATION WITH CLEANUP</c>) is enabled
    /// (default <see langword="false"/>, <c>ADR-003</c>, <c>ADR-012</c>).
    /// </summary>
    public bool AllowAdministrativeDialogCleanup { get; set; }

    /// <summary>
    /// Gets or sets the default number of dead-letter messages returned when <c>maxCount</c> is omitted on
    /// <c>GET /api/v1/endpoints/{name}/dlq</c> (default <c>50</c>).
    /// </summary>
    public int DefaultDeadLetterPeekCount { get; set; } = ServiceBrokerServiceDefaults.DefaultDeadLetterPeekCount;

    /// <summary>
    /// Gets or sets the upper bound for <c>maxCount</c> accepted by dead-letter peek operations (default <c>500</c>).
    /// </summary>
    public int MaxDeadLetterPeekCount { get; set; } = ServiceBrokerServiceDefaults.MaxDeadLetterPeekCount;

    /// <summary>
    /// Gets or sets the default number of pending scheduled messages returned when <c>maxCount</c> is omitted on
    /// <c>GET /api/v1/scheduled</c> (default <c>50</c>).
    /// </summary>
    public int DefaultScheduledPeekCount { get; set; } = ServiceBrokerServiceDefaults.DefaultScheduledPeekCount;

    /// <summary>
    /// Gets or sets the upper bound for <c>maxCount</c> accepted by scheduled message listing operations (default <c>500</c>).
    /// </summary>
    public int MaxScheduledPeekCount { get; set; } = ServiceBrokerServiceDefaults.MaxScheduledPeekCount;

    /// <summary>
    /// Gets or sets the default number of recurring schedules returned when <c>maxCount</c> is omitted on
    /// <c>GET /api/v1/recurring</c> (default <c>50</c>).
    /// </summary>
    public int DefaultRecurringPeekCount { get; set; } = ServiceBrokerServiceDefaults.DefaultRecurringPeekCount;

    /// <summary>
    /// Gets or sets the upper bound for <c>maxCount</c> accepted by recurring schedule listing operations (default <c>500</c>).
    /// </summary>
    public int MaxRecurringPeekCount { get; set; } = ServiceBrokerServiceDefaults.MaxRecurringPeekCount;

    /// <summary>
    /// Gets or sets the upper bound for <c>MaxCount</c> accepted by dead-letter replay operations (default <c>500</c>).
    /// </summary>
    public int MaxDeadLetterReplayCount { get; set; } = ServiceBrokerServiceDefaults.MaxDeadLetterReplayCount;

    /// <summary>
    /// Gets or sets the upper bound for <c>MaxCount</c> accepted by dead-letter purge operations (default <c>5,000</c>).
    /// </summary>
    public int MaxDeadLetterPurgeCount { get; set; } = ServiceBrokerServiceDefaults.MaxDeadLetterPurgeCount;

    /// <summary>
    /// Gets or sets the maximum number of dead-letter queue entries scanned per selective Peek, Replay, or Purge operation
    /// (default <c>5,000</c>).
    /// </summary>
    public int MaxDeadLetterScanCount { get; set; } = ServiceBrokerServiceDefaults.MaxDeadLetterScanCount;

    /// <summary>
    /// Gets or sets the maximum cumulative payload bytes scanned or buffered per selective Peek, Replay, or Purge operation
    /// (default <c>64 MiB</c>).
    /// </summary>
    public long MaxDeadLetterScanBytes { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxDeadLetterScanBytes;

    /// <summary>
    /// Gets or sets the upper bound for <c>MaxDialogs</c> accepted by administrative dialog cleanup operations (default <c>500</c>).
    /// </summary>
    public int MaxDialogCleanupCount { get; set; } = ServiceBrokerServiceDefaults.MaxDialogCleanupCount;

    /// <summary>
    /// Gets or sets the maximum number of <c>sys.transmission_queue</c> error rows returned in management overview diagnostics (default <c>50</c>).
    /// </summary>
    public int MaxTransmissionQueueErrorsCount { get; set; } = ServiceBrokerServiceDefaults.MaxTransmissionQueueErrorsCount;
}
