using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace NotificationSystemDemo.NotificationService.Infrastructure.Persistence;

public sealed class OrderOutboxMessageConfiguration : IEntityTypeConfiguration<OrderOutboxMessage>
{
    public void Configure(EntityTypeBuilder<OrderOutboxMessage> builder)
    {
        builder.ToTable("OutboxMessages");

        builder.HasKey(x => x.Id);

        builder.Property(x => x.Type)
            .HasMaxLength(300)
            .IsRequired();

        builder.Property(x => x.Payload)
            .IsRequired();

        builder.Property(x => x.OccurredOnUtc)
            .IsRequired();

        builder.Property(x => x.Error)
            .HasMaxLength(4000);
    }
}
