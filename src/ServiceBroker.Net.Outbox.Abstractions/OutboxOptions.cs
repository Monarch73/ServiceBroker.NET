namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Base configuration options controlling transactional outbox delivery, retry backoff,
/// consumer inbox deduplication retention, and background cleanup sweeps.
/// </summary>
public class OutboxOptions
{
    /// <summary>Default polling delay between outbox delivery sweeps (1 second).</summary>
    public static readonly TimeSpan DefaultQueryDelay = TimeSpan.FromSeconds(1);

    /// <summary>Default maximum number of outbox messages claimed per delivery poll (100).</summary>
    public const int DefaultQueryMessageLimit = 100;

    /// <summary>Default lease duration for claimed outbox rows (30 seconds).</summary>
    public static readonly TimeSpan DefaultLockDuration = TimeSpan.FromSeconds(30);

    /// <summary>Default retention window for consumer inbox deduplication records (3 days).</summary>
    public static readonly TimeSpan DefaultDuplicateDetectionWindow = TimeSpan.FromDays(3);

    /// <summary>Default retention window for delivered outbox messages (7 days).</summary>
    public static readonly TimeSpan DefaultOutboxRetentionWindow = TimeSpan.FromDays(7);

    /// <summary>Default interval between expiration cleanup sweeps (1 hour).</summary>
    public static readonly TimeSpan DefaultInboxCleanupInterval = TimeSpan.FromHours(1);

    /// <summary>Default maximum rows deleted per cleanup batch (1000).</summary>
    public const int DefaultCleanupBatchSize = 1_000;

    /// <summary>Default initial backoff delay after a transient outbox delivery failure (1 second).</summary>
    public static readonly TimeSpan DefaultDeliveryRetryBaseDelay = TimeSpan.FromSeconds(1);

    /// <summary>Default maximum backoff delay after repeated outbox delivery failures (60 seconds).</summary>
    public static readonly TimeSpan DefaultDeliveryRetryMaxDelay = TimeSpan.FromSeconds(60);

    /// <summary>Gets or sets the polling delay between outbox delivery sweeps when idle.</summary>
    public TimeSpan QueryDelay { get; set; } = DefaultQueryDelay;

    /// <summary>Gets or sets the maximum number of pending outbox messages claimed per poll cycle.</summary>
    public int QueryMessageLimit { get; set; } = DefaultQueryMessageLimit;

    /// <summary>Gets or sets the lease duration assigned when claiming pending outbox messages.</summary>
    public TimeSpan LockDuration { get; set; } = DefaultLockDuration;

    /// <summary>Gets or sets how long processed consumer inbox records are retained for duplicate detection.</summary>
    public TimeSpan DuplicateDetectionWindow { get; set; } = DefaultDuplicateDetectionWindow;

    /// <summary>
    /// Gets or sets how long delivered outbox messages are retained before cleanup.
    /// Set to <see langword="null"/> to disable delivered outbox message purging.
    /// </summary>
    public TimeSpan? OutboxRetentionWindow { get; set; } = DefaultOutboxRetentionWindow;

    /// <summary>Gets or sets the interval between background inbox and outbox cleanup sweeps.</summary>
    public TimeSpan InboxCleanupInterval { get; set; } = DefaultInboxCleanupInterval;

    /// <summary>Gets or sets the maximum number of rows purged in a single cleanup batch.</summary>
    public int CleanupBatchSize { get; set; } = DefaultCleanupBatchSize;

    /// <summary>Gets or sets the base exponential backoff delay applied after a failed delivery attempt.</summary>
    public TimeSpan DeliveryRetryBaseDelay { get; set; } = DefaultDeliveryRetryBaseDelay;

    /// <summary>Gets or sets the maximum exponential backoff delay cap for failed delivery attempts.</summary>
    public TimeSpan DeliveryRetryMaxDelay { get; set; } = DefaultDeliveryRetryMaxDelay;

    /// <summary>Gets or sets whether the background outbox delivery hosted service is disabled.</summary>
    public bool DisableDeliveryService { get; set; }

    /// <summary>Gets or sets whether the background inbox/outbox cleanup hosted service is disabled.</summary>
    public bool DisableInboxCleanupService { get; set; }
}
