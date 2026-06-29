using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using NotificationSystemDemo.OrderService.Infrastructure.Outbox;

namespace NotificationSystemDemo.OrderService.Infrastructure.Persistence;

public sealed class CdcMessageInboxConfiguration : IEntityTypeConfiguration<CdcMessageInbox>
{
    public void Configure(EntityTypeBuilder<CdcMessageInbox> builder)
    {
        builder.ToTable("CdcMessageInbox", "dbo");

        builder.HasKey(x => x.MessageId);

        builder.Property(x => x.MessageId)
            .HasMaxLength(256)
            .IsRequired();

        builder.Property(x => x.Payload)
            .IsRequired();

        builder.Property(x => x.Topic)
            .HasMaxLength(512)
            .IsRequired();

        builder.Property(x => x.Partition)
            .IsRequired();

        builder.Property(x => x.Offset)
            .IsRequired();

        builder.Property(x => x.OperationType)
            .HasMaxLength(1)
            .IsRequired();

        builder.Property(x => x.EntityId)
            .HasMaxLength(256);

        builder.Property(x => x.ProcessedAtUtc)
            .IsRequired();

        builder.Property(x => x.Status)
            .HasMaxLength(1)
            .IsRequired();

        builder.Property(x => x.RetryCount)
            .HasDefaultValue(0);

        builder.Property(x => x.ErrorMessage)
            .HasMaxLength(2000);

        builder.Property(x => x.ExpiresAtUtc);

        // Indices for fast lookups
        builder.HasIndex(x => x.EntityId)
            .HasDatabaseName("IX_CdcMessageInbox_EntityId");

        builder.HasIndex(x => x.Status)
            .HasDatabaseName("IX_CdcMessageInbox_Status");

        builder.HasIndex(x => new { x.Topic, x.Partition, x.Offset })
            .HasDatabaseName("IX_CdcMessageInbox_TopicPartitionOffset");

        builder.HasIndex(x => x.ExpiresAtUtc)
            .HasDatabaseName("IX_CdcMessageInbox_ExpiresAt");
    }
}
