namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Per-destination Service Broker routing and dialog security options (<c>FR-044</c>, <c>SPEC-06</c> Section 4.1, <c>SPEC-10</c> §4.3).
/// </summary>
public sealed class EndpointRoutingOptions
{
    /// <summary>
    /// Gets or sets whether <c>BEGIN DIALOG CONVERSATION</c> emits <c>WITH ENCRYPTION = ON</c>
    /// (default <see langword="false"/> for same-instance dialogs; enable for cross-instance TCP 4022 topologies).
    /// </summary>
    public bool EnableDialogEncryption { get; set; }

    /// <summary>
    /// Gets or sets an optional remote SQL Server Service Broker instance GUID emitted in
    /// <c>TO SERVICE '&lt;targetService&gt;', '&lt;remoteBrokerInstanceGuid&gt;'</c> for cross-database / cross-instance routing.
    /// </summary>
    public Guid? RemoteBrokerInstanceGuid { get; set; }

    /// <summary>
    /// Gets or sets an optional per-endpoint dialog pool size override (clamped to <c>1..256</c>).
    /// </summary>
    public int? DialogPoolSizeOverride { get; set; }

    /// <summary>
    /// Gets or sets an optional <c>RELATED_CONVERSATION_GROUP</c> GUID passed to <c>BEGIN DIALOG CONVERSATION</c>.
    /// </summary>
    public Guid? RelatedConversationGroupId { get; set; }

    /// <summary>
    /// Gets or sets an optional target endpoint slug whose paired native DLQ receives terminal dead-letters
    /// for messages originating from this endpoint.
    /// </summary>
    public string? DeadLetterEndpoint { get; set; }
}
