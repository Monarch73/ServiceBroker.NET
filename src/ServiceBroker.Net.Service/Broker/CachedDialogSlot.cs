namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Cached active dialog handle and rotation counters for a single pool slot.
/// </summary>
/// <param name="conversationHandle">The SQL Server Service Broker conversation handle.</param>
/// <param name="createdAtUtc">The UTC creation timestamp of this dialog.</param>
/// <param name="expiresAtUtc">The UTC expiration timestamp after which this dialog rotates gracefully.</param>
/// <param name="initialMessageCount">The initial persisted message count adopted when loading this slot.</param>
public sealed class CachedDialogSlot(
    Guid conversationHandle,
    DateTimeOffset createdAtUtc,
    DateTimeOffset expiresAtUtc,
    long initialMessageCount)
{
    private long _messageCount = initialMessageCount;

    /// <summary>Gets the SQL Server Service Broker conversation handle.</summary>
    public Guid ConversationHandle { get; } = conversationHandle;

    /// <summary>Gets the UTC creation timestamp of this dialog.</summary>
    public DateTimeOffset CreatedAtUtc { get; } = createdAtUtc;

    /// <summary>Gets the UTC expiration timestamp after which this dialog rotates gracefully.</summary>
    public DateTimeOffset ExpiresAtUtc { get; } = expiresAtUtc;

    /// <summary>Gets the number of messages sent on this dialog handle so far.</summary>
    public long MessageCount => Volatile.Read(ref _messageCount);

    /// <summary>Atomically increments the sent message count for this slot.</summary>
    public long IncrementMessageCount() => Interlocked.Increment(ref _messageCount);
}
