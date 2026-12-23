using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

public sealed class SecondaryOutboxTestDbContext : DbContext
{
    public SecondaryOutboxTestDbContext(DbContextOptions<SecondaryOutboxTestDbContext> options)
        : base(options)
    {
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);
        modelBuilder.AddServiceBrokerOutboxInboxEntities();
    }
}
