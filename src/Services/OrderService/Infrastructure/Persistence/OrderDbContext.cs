using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.OrderService.Domain.Entities;
using NotificationSystemDemo.OrderService.Infrastructure.Outbox;

namespace NotificationSystemDemo.OrderService.Infrastructure.Persistence;

public sealed class OrderDbContext : DbContext
{
    public OrderDbContext(DbContextOptions<OrderDbContext> options)
        : base(options)
    {
    }

    public DbSet<Order> Orders => Set<Order>();

    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    public DbSet<CdcMessageInbox> CdcMessageInbox => Set<CdcMessageInbox>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyConfiguration(new OrderEntityConfiguration());
        modelBuilder.ApplyConfiguration(new OutboxMessageConfiguration());
        modelBuilder.ApplyConfiguration(new CdcMessageInboxConfiguration());
        base.OnModelCreating(modelBuilder);
    }
}
