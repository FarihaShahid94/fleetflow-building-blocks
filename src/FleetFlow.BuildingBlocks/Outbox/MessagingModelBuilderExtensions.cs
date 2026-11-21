using FleetFlow.BuildingBlocks.Idempotency;
using Microsoft.EntityFrameworkCore;

namespace FleetFlow.BuildingBlocks.Outbox;

public static class MessagingModelBuilderExtensions
{
    /// <summary>Adds OutboxMessages and ProcessedMessages tables to a service's own database.</summary>
    public static ModelBuilder AddOutboxAndInbox(this ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OutboxMessage>(b =>
        {
            b.ToTable("outbox_messages");
            b.HasKey(x => x.Id);
            b.Property(x => x.Id).ValueGeneratedNever();
            b.Property(x => x.Type).HasMaxLength(256).IsRequired();
            b.Property(x => x.Topic).HasMaxLength(128).IsRequired();
            b.Property(x => x.PartitionKey).HasMaxLength(128).IsRequired();
            b.Property(x => x.Payload).HasColumnType("jsonb").IsRequired();
            b.Property(x => x.CorrelationId).HasMaxLength(64);
            b.Property(x => x.LastError).HasMaxLength(2000);
            // The publisher only ever scans unpublished rows in order; a partial index keeps that scan
            // small no matter how many published rows have accumulated.
            b.HasIndex(x => x.OccurredAt)
                .HasDatabaseName("ix_outbox_unpublished")
                .HasFilter("\"PublishedAt\" IS NULL");
        });

        modelBuilder.Entity<ProcessedMessage>(b =>
        {
            b.ToTable("processed_messages");
            b.HasKey(x => new { x.MessageId, x.Consumer });
            b.Property(x => x.Consumer).HasMaxLength(128);
        });

        return modelBuilder;
    }
}
