namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Immutable SQL Server Service Broker catalog readiness snapshot consumed by health checks (<c>FR-042</c>).
/// </summary>
/// <param name="IsBrokerEnabled">Whether <c>is_broker_enabled</c> is enabled on the target database.</param>
/// <param name="QueueStatuses">Per-queue <c>is_receive_enabled</c> flags keyed by queue name.</param>
/// <param name="TransmissionQueueStats">
/// Optional <c>sys.transmission_queue</c> total and error counts, or <see langword="null"/> if not requested
/// or denied due to insufficient permissions.
/// </param>
/// <param name="DeadLetterQueueDepth">
/// Optional aggregate dead-letter queue row count across the target schema, or <see langword="null"/> if not requested
/// or denied due to insufficient permissions.
/// </param>
public sealed record BrokerReadinessCatalogSnapshot(
    bool IsBrokerEnabled,
    IReadOnlyDictionary<string, bool> QueueStatuses,
    (long TotalCount, long ErrorCount)? TransmissionQueueStats,
    long? DeadLetterQueueDepth);
