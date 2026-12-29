using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Tier 3 bounded in-memory LRU tracker counting consecutive uncommittable outer SQL rollbacks,
/// client crash/disconnect aborts, lease expirations, and deadlocks per <c>(ConversationHandle, MessageSequenceNumber)</c>
/// (<c>FR-039</c>, <c>ADR-008</c>, <c>SPEC-08</c> §4.3, <c>SPEC-09</c> §6.2).
/// Quarantines messages to native DLQ at <c>PoisonRollbackThreshold</c> (default <c>3 &lt; 5</c>). Endpoint queues
/// default to <c>POISON_MESSAGE_HANDLING (STATUS = OFF)</c>, while dead-letter and system queues retain <c>ON</c>
/// to halt repeated rollback loops at the SQL Server boundary.
/// </summary>
public sealed class PoisonMessageGuard
{
    /// <summary>Minimum allowed consecutive rollback threshold before quarantine (<c>SPEC-08</c> §4.3).</summary>
    public const int MinRollbackThreshold = ServiceBrokerServiceDefaults.MinPoisonRollbackThreshold;

    /// <summary>Default consecutive rollback threshold before quarantine (<c>SPEC-08</c> §4.3).</summary>
    public const int DefaultRollbackThreshold = ServiceBrokerServiceDefaults.DefaultPoisonRollbackThreshold;

    /// <summary>Maximum allowed consecutive rollback threshold before SQL Server's 5-rollback queue disable (<c>SPEC-08</c> §4.3).</summary>
    public const int MaxRollbackThreshold = ServiceBrokerServiceDefaults.MaxPoisonRollbackThreshold;

    /// <summary>Default maximum LRU entry capacity (<c>SPEC-08</c> §4.3, <c>SPEC-09</c> §6.2).</summary>
    public const int DefaultMaxEntries = 10_000;

    /// <summary>Default separate consecutive deadlock threshold before quarantine (<c>SPEC-08</c> §4.3).</summary>
    public const int DefaultDeadlockThreshold = 4;

    private const int InitialMapCapacity = 256;

    private readonly Lock _sync = new();
    private readonly Dictionary<MessageKey, LinkedListNode<TrackedEntry>> _map;
    private readonly LinkedList<TrackedEntry> _lru = new();
    private readonly int _maxEntries;
    private readonly int _deadlockThreshold;

    /// <summary>
    /// Initializes a new instance of the <see cref="PoisonMessageGuard"/> class.
    /// </summary>
    /// <param name="maxEntries">Maximum bounded LRU capacity (default 10,000).</param>
    /// <param name="deadlockThreshold">Consecutive deadlock threshold before quarantine (default 4).</param>
    public PoisonMessageGuard(
        int maxEntries = DefaultMaxEntries,
        int deadlockThreshold = DefaultDeadlockThreshold)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxEntries, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(deadlockThreshold, 1);

        _maxEntries = maxEntries;
        _deadlockThreshold = deadlockThreshold;
        _map = new Dictionary<MessageKey, LinkedListNode<TrackedEntry>>(Math.Min(maxEntries, InitialMapCapacity));
    }

    /// <summary>Gets the current number of tracked message keys in the LRU cache.</summary>
    public int Count
    {
        get
        {
            lock (_sync)
            {
                return _map.Count;
            }
        }
    }

    /// <summary>
    /// Records an outer rollback or deadlock for <paramref name="conversationHandle"/> and <paramref name="messageSequenceNumber"/>.
    /// </summary>
    /// <returns>The updated rollback or deadlock failure count for this message.</returns>
    public int RecordFailure(
        Guid conversationHandle,
        long messageSequenceNumber,
        bool isDeadlock = false,
        string? lastReason = null)
    {
        var key = new MessageKey(conversationHandle, messageSequenceNumber);
        lock (_sync)
        {
            if (_map.TryGetValue(key, out LinkedListNode<TrackedEntry>? node))
            {
                _lru.Remove(node);
                _lru.AddFirst(node);

                if (isDeadlock)
                {
                    node.Value.DeadlockCount++;
                }
                else
                {
                    node.Value.RollbackCount++;
                }

                if (!string.IsNullOrWhiteSpace(lastReason))
                {
                    node.Value.LastReason = lastReason;
                }

                return isDeadlock ? node.Value.DeadlockCount : node.Value.RollbackCount;
            }

            if (_map.Count >= _maxEntries && _lru.Last is { } oldest)
            {
                _map.Remove(oldest.Value.Key);
                _lru.RemoveLast();
            }

            var entry = new TrackedEntry(key)
            {
                RollbackCount = isDeadlock ? 0 : 1,
                DeadlockCount = isDeadlock ? 1 : 0,
                LastReason = lastReason ?? "Uncommitted outer SQL rollback.",
            };
            var newNode = new LinkedListNode<TrackedEntry>(entry);
            _lru.AddFirst(newNode);
            _map[key] = newNode;

            return isDeadlock ? entry.DeadlockCount : entry.RollbackCount;
        }
    }

    /// <summary>
    /// Returns <see langword="true"/> when the message has reached or exceeded <paramref name="rollbackThreshold"/>
    /// (or the separate deadlock threshold) and should be quarantined directly to native DLQ before dispatching again.
    /// </summary>
    public bool ShouldQuarantine(
        Guid conversationHandle,
        long messageSequenceNumber,
        int rollbackThreshold,
        out int failureCount,
        out string? lastReason)
    {
        int clampedThreshold = Math.Clamp(rollbackThreshold, MinRollbackThreshold, MaxRollbackThreshold);
        var key = new MessageKey(conversationHandle, messageSequenceNumber);
        lock (_sync)
        {
            if (_map.TryGetValue(key, out LinkedListNode<TrackedEntry>? node))
            {
                if (node.Value.RollbackCount >= clampedThreshold)
                {
                    failureCount = node.Value.RollbackCount;
                    lastReason = node.Value.LastReason;
                    return true;
                }

                if (node.Value.DeadlockCount >= _deadlockThreshold)
                {
                    failureCount = node.Value.DeadlockCount;
                    lastReason = node.Value.LastReason;
                    return true;
                }
            }

            failureCount = 0;
            lastReason = null;
            return false;
        }
    }

    /// <summary>
    /// Removes tracking state for a message once it commits or is quarantined.
    /// </summary>
    public void Clear(Guid conversationHandle, long messageSequenceNumber)
    {
        var key = new MessageKey(conversationHandle, messageSequenceNumber);
        lock (_sync)
        {
            if (_map.TryGetValue(key, out LinkedListNode<TrackedEntry>? node))
            {
                _map.Remove(key);
                _lru.Remove(node);
            }
        }
    }

    private readonly record struct MessageKey(Guid ConversationHandle, long MessageSequenceNumber);

    private sealed class TrackedEntry(MessageKey key)
    {
        public MessageKey Key { get; } = key;
        public int RollbackCount { get; set; }
        public int DeadlockCount { get; set; }
        public string LastReason { get; set; } = string.Empty;
    }
}
