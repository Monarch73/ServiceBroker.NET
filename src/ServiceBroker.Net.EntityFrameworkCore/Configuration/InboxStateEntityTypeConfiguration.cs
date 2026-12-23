using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using ServiceBroker.Net.EntityFrameworkCore.Entities;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Configures the EF Core relational schema, unique constraint, and indexes for <see cref="InboxState"/>.
/// </summary>
public sealed class InboxStateEntityTypeConfiguration : IEntityTypeConfiguration<InboxState>
{
    /// <summary>Maximum column length for <see cref="InboxState.EndpointName"/>.</summary>
    public const int EndpointNameMaxLength = 256;

    private readonly OutboxModelOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxStateEntityTypeConfiguration"/> class
    /// using default <see cref="OutboxModelOptions"/>.
    /// </summary>
    public InboxStateEntityTypeConfiguration()
        : this(new OutboxModelOptions())
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxStateEntityTypeConfiguration"/> class.
    /// </summary>
    /// <param name="options">Model mapping options.</param>
    public InboxStateEntityTypeConfiguration(OutboxModelOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    /// <inheritdoc />
    public void Configure(EntityTypeBuilder<InboxState> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.ToTable(_options.InboxTableName, _options.Schema);

        builder.HasKey(s => s.Id)
            .HasName("PK_InboxStates");

        builder.Property(s => s.Id)
            .ValueGeneratedOnAdd();

        builder.Property(s => s.MessageId)
            .IsRequired();

        builder.Property(s => s.EndpointName)
            .HasMaxLength(EndpointNameMaxLength)
            .IsRequired();

        builder.Property(s => s.ReceivedAtUtc)
            .IsRequired();

        builder.Property(s => s.ConcurrencyToken)
            .IsConcurrencyToken()
            .IsRequired();

        builder.HasIndex(s => new { s.MessageId, s.EndpointName })
            .HasDatabaseName("IX_InboxStates_MessageId_EndpointName")
            .IsUnique();

        IndexBuilder<InboxState> processedIndex = builder
            .HasIndex(s => s.ProcessedAtUtc)
            .HasDatabaseName("IX_InboxStates_ProcessedAtUtc");

        if (_options.EnableFilteredIndexes)
        {
            processedIndex.HasFilter(_options.ProcessedInboxIndexFilter);
        }
    }
}
