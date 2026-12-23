using Microsoft.EntityFrameworkCore;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

public sealed class UnconfiguredOutboxTestDbContext : DbContext
{
    public UnconfiguredOutboxTestDbContext(DbContextOptions<UnconfiguredOutboxTestDbContext> options)
        : base(options)
    {
    }
}
