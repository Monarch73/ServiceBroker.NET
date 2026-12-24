using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using ServiceBroker.Net.EntityFrameworkCore.Entities;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Configures the EF Core relational schema, column constraints, and indexes for <see cref="OutboxMessage"/>.
/// </summary>
public sealed class OutboxMessageEntityTypeConfiguration : IEntityTypeConfiguration<OutboxMessage>
{
    /// <summary>Maximum column length for <see cref="OutboxMessage.InboxEndpointName"/> and <see cref="OutboxMessage.EndpointName"/>.</summary>
    public const int EndpointNameMaxLength = 256;

    /// <summary>Maximum column length for <see cref="OutboxMessage.PartitionKey"/>.</summary>
    public const int PartitionKeyMaxLength = 256;

    /// <summary>Maximum column length for <see cref="OutboxMessage.PrimaryMessageType"/>.</summary>
    public const int PrimaryMessageTypeMaxLength = 512;

    /// <summary>Maximum column length for <see cref="OutboxMessage.TraceParent"/>.</summary>
    public const int TraceParentMaxLength = 128;

    /// <summary>Maximum column length for <see cref="OutboxMessage.TraceState"/>.</summary>
    public const int TraceStateMaxLength = 1024;

    /// <summary>Maximum column length for <see cref="OutboxMessage.LastError"/>.</summary>
    public const int LastErrorMaxLength = 2048;

    private readonly OutboxModelOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxMessageEntityTypeConfiguration"/> class
    /// using default <see cref="OutboxModelOptions"/>.
    /// </summary>
    public OutboxMessageEntityTypeConfiguration()
        : this(new OutboxModelOptions())
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxMessageEntityTypeConfiguration"/> class.
    /// </summary>
    /// <param name="options">Model mapping options.</param>
    public OutboxMessageEntityTypeConfiguration(OutboxModelOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    /// <inheritdoc />
    public void Configure(EntityTypeBuilder<OutboxMessage> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.ToTable(_options.OutboxTableName, _options.Schema);

        builder.HasKey(m => m.SequenceNumber)
            .HasName("PK_OutboxMessages");

        builder.Property(m => m.SequenceNumber)
            .ValueGeneratedOnAdd();

        builder.Property(m => m.MessageId)
            .IsRequired();

        builder.Property(m => m.InboxEndpointName)
            .HasMaxLength(EndpointNameMaxLength);

        builder.Property(m => m.OperationKind)
            .HasConversion<int>()
            .IsRequired();

        builder.Property(m => m.EndpointName)
            .HasMaxLength(EndpointNameMaxLength)
            .IsRequired();

        builder.Property(m => m.PartitionKey)
            .HasMaxLength(PartitionKeyMaxLength);

        builder.Property(m => m.PrimaryMessageType)
            .HasMaxLength(PrimaryMessageTypeMaxLength)
            .IsRequired();

        builder.Property(m => m.MessageTypesJson)
            .IsRequired();

        builder.Property(m => m.TraceParent)
            .HasMaxLength(TraceParentMaxLength);

        builder.Property(m => m.TraceState)
            .HasMaxLength(TraceStateMaxLength);

        builder.Property(m => m.EnvelopeJsonUtf8)
            .IsRequired();

        builder.Property(m => m.CreatedAtUtc)
            .IsRequired();

        builder.Property(m => m.AttemptCount)
            .HasDefaultValue(0)
            .IsRequired();

        builder.Property(m => m.LastError)
            .HasMaxLength(LastErrorMaxLength);

        IndexBuilder<OutboxMessage> pendingIndex = builder
            .HasIndex(m => new { m.SequenceNumber, m.NextAttemptAtUtc, m.LockedUntilUtc })
            .HasDatabaseName("IX_OutboxMessages_Pending");

        IndexBuilder<OutboxMessage> deliveredIndex = builder
            .HasIndex(m => m.DeliveredAtUtc)
            .HasDatabaseName("IX_OutboxMessages_DeliveredAtUtc");

        IndexBuilder<OutboxMessage> lockedIndex = builder
            .HasIndex(m => m.LockId)
            .HasDatabaseName("IX_OutboxMessages_LockId");

        builder
            .HasIndex(m => m.ScheduleTokenId)
            .HasDatabaseName("IX_OutboxMessages_ScheduleTokenId");

        if (_options.EnableFilteredIndexes)
        {
            pendingIndex.HasFilter(_options.PendingOutboxIndexFilter);
            deliveredIndex.HasFilter(_options.DeliveredOutboxIndexFilter);
            lockedIndex.HasFilter(_options.LockedOutboxIndexFilter);
        }
    }
}
