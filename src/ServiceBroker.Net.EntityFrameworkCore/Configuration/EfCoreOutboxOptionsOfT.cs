using Microsoft.EntityFrameworkCore;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Typed wrapper associating <see cref="EfCoreOutboxOptions"/> with a specific <typeparamref name="TDbContext"/>
/// so multiple independent <see cref="DbContext"/> types can be registered in the same DI container.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class EfCoreOutboxOptions<TDbContext>
    where TDbContext : DbContext
{
    /// <summary>
    /// Initializes a new instance of the <see cref="EfCoreOutboxOptions{TDbContext}"/> class.
    /// </summary>
    /// <param name="options">The validated outbox/inbox options for <typeparamref name="TDbContext"/>.</param>
    public EfCoreOutboxOptions(EfCoreOutboxOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        Options = options;
    }

    /// <summary>Gets the validated EF Core outbox/inbox options for <typeparamref name="TDbContext"/>.</summary>
    public EfCoreOutboxOptions Options { get; }
}
