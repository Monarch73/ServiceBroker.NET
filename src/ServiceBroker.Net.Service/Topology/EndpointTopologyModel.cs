using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes a receive endpoint together with its primary and dead-letter queues and services.
/// </summary>
/// <param name="EndpointName">Logical endpoint slug.</param>
/// <param name="QueueName">Primary native queue name.</param>
/// <param name="ServiceUri">Primary native service URI.</param>
/// <param name="DeadLetterQueueName">Paired native DLQ queue name.</param>
/// <param name="DeadLetterServiceUri">Paired native DLQ service URI.</param>
/// <param name="EnableNativePoisonMessageHandling">Whether native poison handling is enabled on the primary queue.</param>
/// <param name="DeadLetterEndpoint">Optional custom target endpoint slug whose paired native DLQ receives terminal dead-letters.</param>
/// <param name="IsTemporary">Whether this endpoint is an ephemeral per-instance fan-out endpoint.</param>
/// <param name="HasDeadLetterQueue">Whether a paired native DLQ queue and service are provisioned for this endpoint.</param>
public sealed record EndpointTopologyModel(
    string EndpointName,
    string QueueName,
    string ServiceUri,
    string DeadLetterQueueName,
    string DeadLetterServiceUri,
    bool EnableNativePoisonMessageHandling,
    string? DeadLetterEndpoint = null,
    bool IsTemporary = false,
    bool HasDeadLetterQueue = true)
{
    /// <summary>
    /// Gets the cardinality-safe destination name emitted on OpenTelemetry metrics (<c>"tmp:*"</c> for temporary endpoints).
    /// </summary>
    public string MetricEndpointName => ServiceBrokerDiagnostics.GetMetricDestinationName(EndpointName, IsTemporary);
}
