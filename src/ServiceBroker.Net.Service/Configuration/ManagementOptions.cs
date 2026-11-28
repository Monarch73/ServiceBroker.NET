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
}
