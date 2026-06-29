using Microsoft.EntityFrameworkCore;
using NotificationSystemDemo.NotificationService.Domain.Entities;

namespace NotificationSystemDemo.NotificationService.Infrastructure.Persistence;

public sealed class NotificationDbContext : DbContext
{
    public NotificationDbContext(DbContextOptions<NotificationDbContext> options)
        : base(options)
    {
    }

    public DbSet<Notification> Notifications => Set<Notification>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyConfiguration(new NotificationEntityConfiguration());
        base.OnModelCreating(modelBuilder);
    }
}
