using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

public sealed class OutboxTestDbContext : DbContext
{
    private readonly Action<OutboxModelOptions>? _configureOutboxModel;

    public OutboxTestDbContext(
        DbContextOptions<OutboxTestDbContext> options,
        Action<OutboxModelOptions>? configureOutboxModel = null,
        string? modelCacheKey = null)
        : base(options)
    {
        _configureOutboxModel = configureOutboxModel;
        ModelCacheKey = modelCacheKey;
    }

    public string? ModelCacheKey { get; }

    public DbSet<TestOrderEntity> Orders => Set<TestOrderEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<TestOrderEntity>(builder =>
        {
            builder.ToTable("Orders");
            builder.HasKey(o => o.Id);
            builder.Property(o => o.OrderNumber).HasMaxLength(64).IsRequired();
        });

        modelBuilder.AddServiceBrokerOutboxInboxEntities(_configureOutboxModel);
    }
}
