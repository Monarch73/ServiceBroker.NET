using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Base EF Core entity configuration class for saga state types. Applies the standard primary key,
/// required <see cref="ISagaState.CurrentState"/> length, optimistic <see cref="ISagaState.Version"/>
/// concurrency token, and state index before invoking custom subclass mappings.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public abstract class SagaClassMap<TState> : IEntityTypeConfiguration<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Gets the optional database schema containing the saga state table.
    /// Returns <see langword="null"/> to use the model's default schema.
    /// </summary>
    protected virtual string? Schema => null;

    /// <summary>
    /// Gets the optional relational table name mapped to <typeparamref name="TState"/>.
    /// Returns <see langword="null"/> to use the CLR type name of <typeparamref name="TState"/>.
    /// </summary>
    protected virtual string? TableName => null;

    /// <summary>
    /// Gets the maximum column length for <see cref="ISagaState.CurrentState"/>.
    /// Defaults to <see cref="SagaModelOptions{TState}.DefaultCurrentStateMaxLength"/>.
    /// </summary>
    protected virtual int CurrentStateMaxLength => SagaModelOptions<TState>.DefaultCurrentStateMaxLength;

    /// <inheritdoc />
    public void Configure(EntityTypeBuilder<TState> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var options = new SagaModelOptions<TState>
        {
            Schema = Schema,
            CurrentStateMaxLength = CurrentStateMaxLength,
        };

        if (!string.IsNullOrWhiteSpace(TableName))
        {
            options.TableName = TableName;
        }

        SagaStateEntityTypeConfiguration<TState>.ApplyCoreConfiguration(builder, options);
        ConfigureEntity(builder);
    }

    /// <summary>
    /// Applies custom saga entity mappings after the standard keys, indexes, and concurrency token
    /// have been configured.
    /// </summary>
    /// <param name="builder">The EF Core entity type builder for <typeparamref name="TState"/>.</param>
    protected virtual void ConfigureEntity(EntityTypeBuilder<TState> builder)
    {
    }
}
