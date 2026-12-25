namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Result of a bounded, streaming non-destructive dead-letter queue peek operation.
/// </summary>
/// <param name="Entries">Matched DLQ entries (at most <c>maxMatches</c>).</param>
/// <param name="ScannedCount">Total DLQ entries inspected during the scan.</param>
/// <param name="HasMore"><see langword="true"/> when additional matching or unscanned rows remain beyond scan/match bounds.</param>
public sealed record DeadLetterPeekBatch(
    IReadOnlyList<DeadLetterQueueEntry> Entries,
    int ScannedCount,
    bool HasMore);
