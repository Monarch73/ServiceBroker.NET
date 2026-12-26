namespace ServiceBroker.Net.Management;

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
    long ReceiveBatchCount,
    string? DeadLetterEndpoint = null,
    bool IsTemporary = false,
    DateTimeOffset? ExpiresAtUtc = null,
    string? OwnerInstanceId = null,
    bool HasDeadLetterQueue = true);
