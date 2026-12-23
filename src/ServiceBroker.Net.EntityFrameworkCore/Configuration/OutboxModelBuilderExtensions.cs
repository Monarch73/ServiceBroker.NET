using Microsoft.EntityFrameworkCore;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// <see cref="ModelBuilder"/> extension methods for registering the ServiceBroker.NET
/// transactional outbox and consumer inbox entities in an application <see cref="DbContext"/>.
/// </summary>
public static class OutboxModelBuilderExtensions
{
    /// <summary>
    /// Adds the <see cref="Entities.OutboxMessage"/> and <see cref="Entities.InboxState"/> entity mappings
    /// and indexes to the specified <paramref name="modelBuilder"/>.
    /// </summary>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="configure">Optional callback to customize schema, table names, or index filters.</param>
    /// <returns>The same <paramref name="modelBuilder"/> for fluent chaining.</returns>
    public static ModelBuilder AddServiceBrokerOutboxInboxEntities(
        this ModelBuilder modelBuilder,
        Action<OutboxModelOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        var options = new OutboxModelOptions();
        configure?.Invoke(options);

        modelBuilder.ApplyConfiguration(new OutboxMessageEntityTypeConfiguration(options));
        modelBuilder.ApplyConfiguration(new InboxStateEntityTypeConfiguration(options));
        return modelBuilder;
    }
}
