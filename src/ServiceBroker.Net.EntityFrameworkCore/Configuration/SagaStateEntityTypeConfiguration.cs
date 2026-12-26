using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Configures the EF Core relational schema, primary key, concurrency token, and state index
/// for a saga state entity <typeparamref name="TState"/>.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public sealed class SagaStateEntityTypeConfiguration<TState> : IEntityTypeConfiguration<TState>
    where TState : class, ISagaState
{
    private readonly SagaModelOptions<TState> _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaStateEntityTypeConfiguration{TState}"/> class
    /// using default <see cref="SagaModelOptions{TState}"/>.
    /// </summary>
    public SagaStateEntityTypeConfiguration()
        : this(new SagaModelOptions<TState>())
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaStateEntityTypeConfiguration{TState}"/> class.
    /// </summary>
    /// <param name="options">Model mapping options for <typeparamref name="TState"/>.</param>
    public SagaStateEntityTypeConfiguration(SagaModelOptions<TState> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    /// <inheritdoc />
    public void Configure(EntityTypeBuilder<TState> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ApplyCoreConfiguration(builder, _options);
    }

    internal static void ApplyCoreConfiguration(
        EntityTypeBuilder<TState> builder,
        SagaModelOptions<TState> options)
    {
        builder.ToTable(options.TableName, options.Schema);

        builder.HasKey(s => s.CorrelationId)
            .HasName($"PK_{options.TableName}");

        builder.Property(s => s.CorrelationId)
            .ValueGeneratedNever()
            .IsRequired();

        builder.Property(s => s.CurrentState)
            .HasMaxLength(options.CurrentStateMaxLength)
            .IsRequired();

        builder.Property(s => s.Version)
            .IsConcurrencyToken()
            .IsRequired();

        builder.HasIndex(s => s.CurrentState)
            .HasDatabaseName($"IX_{options.TableName}_CurrentState");
    }
}
