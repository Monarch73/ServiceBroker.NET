namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Declarative topology configuration for a single receive endpoint managed by <c>ServiceBroker.Net.Service</c>.
/// </summary>
/// <param name="EndpointName">Lowercase endpoint slug (e.g., <c>orders</c>).</param>
/// <param name="EnableNativePoisonMessageHandling">
/// Whether SQL Server native <c>POISON_MESSAGE_HANDLING (STATUS = ON)</c> is enabled on the endpoint queue (default <see langword="false"/>).
/// </param>
/// <param name="DeadLetterEndpoint">
/// Optional target endpoint slug whose paired native DLQ receives terminal dead-letters for this endpoint.
/// </param>
public sealed record EndpointTopologyDefinition(
    string EndpointName,
    bool EnableNativePoisonMessageHandling = false,
    string? DeadLetterEndpoint = null);
