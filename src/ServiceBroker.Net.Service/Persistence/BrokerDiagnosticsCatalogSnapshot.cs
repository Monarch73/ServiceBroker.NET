using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Immutable SQL Server Service Broker catalog and DMV snapshot backing pipeline diagnostics (<c>FR-048</c>, <c>FR-049</c>).
/// </summary>
/// <param name="IsBrokerEnabled">Whether <c>is_broker_enabled</c> is enabled on the target database.</param>
/// <param name="QueueStats">Per-queue receive status and partition row count keyed by queue name.</param>
/// <param name="QueueServiceUris">Per-queue primary Service Broker service URI keyed by queue name.</param>
/// <param name="ConversationStates">Aggregated <c>sys.conversation_endpoints</c> state histogram.</param>
/// <param name="TransmissionErrors">Recent transmission errors from <c>sys.transmission_queue</c>.</param>
public sealed record BrokerDiagnosticsCatalogSnapshot(
    bool IsBrokerEnabled,
    IReadOnlyDictionary<string, (bool IsReceiveEnabled, long RowCount)> QueueStats,
    IReadOnlyDictionary<string, string> QueueServiceUris,
    IReadOnlyList<ConversationStateCountDto> ConversationStates,
    IReadOnlyList<TransmissionQueueErrorDto> TransmissionErrors);
