using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;

namespace ServiceBroker.Net.EntityFrameworkCore;

/// <summary>
/// Receive-endpoint extension methods enabling EF Core transactional consumer inbox deduplication.
/// </summary>
public static class EntityFrameworkInboxEndpointExtensions
{
    /// <summary>
    /// Adds <see cref="InboxConsumeFilter{TDbContext}"/> to this receive endpoint so incoming deliveries
    /// are deduplicated by <c>(MessageId, EndpointName)</c> and downstream sends/publishes are staged
    /// atomically into the transactional outbox.
    /// </summary>
    /// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
    /// <param name="configurator">The receive endpoint configurator.</param>
    /// <returns>The same <paramref name="configurator"/> for fluent chaining.</returns>
    public static IReceiveEndpointConfigurator UseEntityFrameworkInbox<TDbContext>(
        this IReceiveEndpointConfigurator configurator)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(configurator);
        return configurator.AddConsumeFilter<InboxConsumeFilter<TDbContext>>();
    }
}
