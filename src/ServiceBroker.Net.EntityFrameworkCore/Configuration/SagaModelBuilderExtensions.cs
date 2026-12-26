using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// <see cref="ModelBuilder"/> extension methods for registering ServiceBroker.NET saga state entities
/// in an application <see cref="DbContext"/>.
/// </summary>
public static class SagaModelBuilderExtensions
{
    /// <summary>
    /// Configures the relational mapping, primary key, concurrency token, and state index for
    /// <typeparamref name="TState"/> using <see cref="SagaStateEntityTypeConfiguration{TState}"/>.
    /// </summary>
    /// <typeparam name="TState">The saga state type.</typeparam>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="configure">Optional callback customizing table name, schema, or state length.</param>
    /// <returns>The same <paramref name="modelBuilder"/> for fluent chaining.</returns>
    public static ModelBuilder AddServiceBrokerSagaState<TState>(
        this ModelBuilder modelBuilder,
        Action<SagaModelOptions<TState>>? configure = null)
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        var options = new SagaModelOptions<TState>();
        configure?.Invoke(options);

        modelBuilder.ApplyConfiguration(new SagaStateEntityTypeConfiguration<TState>(options));
        return modelBuilder;
    }
}
