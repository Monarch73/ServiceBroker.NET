namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Model-mapping options controlling schema, table names, and filtered index expressions
/// for the EF Core transactional outbox and consumer inbox entities.
/// </summary>
public sealed class OutboxModelOptions
{
    /// <summary>Default table name for transactional outbox messages.</summary>
    public const string DefaultOutboxTableName = "OutboxMessages";

    /// <summary>Default table name for consumer inbox deduplication records.</summary>
    public const string DefaultInboxTableName = "InboxStates";

    /// <summary>Default ANSI-quoted filter predicate for pending outbox messages.</summary>
    public const string DefaultPendingOutboxIndexFilter = "\"DeliveredAtUtc\" IS NULL";

    /// <summary>Default ANSI-quoted filter predicate for delivered outbox messages.</summary>
    public const string DefaultDeliveredOutboxIndexFilter = "\"DeliveredAtUtc\" IS NOT NULL";

    /// <summary>Default ANSI-quoted filter predicate for locked outbox messages.</summary>
    public const string DefaultLockedOutboxIndexFilter = "\"LockId\" IS NOT NULL";

    /// <summary>Default ANSI-quoted filter predicate for processed inbox states.</summary>
    public const string DefaultProcessedInboxIndexFilter = "\"ProcessedAtUtc\" IS NOT NULL";

    /// <summary>
    /// Gets or sets the optional database schema containing the outbox and inbox tables.
    /// When <see langword="null"/>, EF Core uses the model's default schema.
    /// </summary>
    public string? Schema { get; set; }

    /// <summary>Gets or sets the table name mapped to <see cref="Entities.OutboxMessage"/>.</summary>
    public string OutboxTableName
    {
        get;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            field = value;
        }
    } = DefaultOutboxTableName;

    /// <summary>Gets or sets the table name mapped to <see cref="Entities.InboxState"/>.</summary>
    public string InboxTableName
    {
        get;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            field = value;
        }
    } = DefaultInboxTableName;

    /// <summary>
    /// Gets or sets whether filtered indexes are configured on nullable status columns.
    /// Disable for database engines that do not support filtered indexes.
    /// </summary>
    public bool EnableFilteredIndexes { get; set; } = true;

    /// <summary>Gets or sets the SQL filter predicate for <c>IX_OutboxMessages_Pending</c>.</summary>
    public string PendingOutboxIndexFilter { get; set; } = DefaultPendingOutboxIndexFilter;

    /// <summary>Gets or sets the SQL filter predicate for <c>IX_OutboxMessages_DeliveredAtUtc</c>.</summary>
    public string DeliveredOutboxIndexFilter { get; set; } = DefaultDeliveredOutboxIndexFilter;

    /// <summary>Gets or sets the SQL filter predicate for <c>IX_OutboxMessages_LockId</c>.</summary>
    public string LockedOutboxIndexFilter { get; set; } = DefaultLockedOutboxIndexFilter;

    /// <summary>Gets or sets the SQL filter predicate for <c>IX_InboxStates_ProcessedAtUtc</c>.</summary>
    public string ProcessedInboxIndexFilter { get; set; } = DefaultProcessedInboxIndexFilter;
}
