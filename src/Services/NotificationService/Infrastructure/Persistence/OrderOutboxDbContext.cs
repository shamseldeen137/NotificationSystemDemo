using Microsoft.EntityFrameworkCore;

namespace NotificationSystemDemo.NotificationService.Infrastructure.Persistence;

public sealed class OrderOutboxDbContext : DbContext
{
    public OrderOutboxDbContext(DbContextOptions<OrderOutboxDbContext> options)
        : base(options)
    {
    }

    public DbSet<OrderOutboxMessage> OutboxMessages => Set<OrderOutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyConfiguration(new OrderOutboxMessageConfiguration());
        base.OnModelCreating(modelBuilder);
    }
}
