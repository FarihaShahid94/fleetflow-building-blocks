using MassTransit;
using Microsoft.EntityFrameworkCore;

namespace FleetFlow.BuildingBlocks.Messaging;

public static class MassTransitModelBuilderExtensions
{
    /// <summary>
    /// Adds MassTransit's inbox and outbox tables (mt_inbox_state, mt_outbox_message, mt_outbox_state).
    /// These are separate from the Kafka outbox_messages and processed_messages tables: RabbitMQ commands
    /// go through MassTransit, Kafka facts through FleetFlow's own publisher.
    /// </summary>
    public static ModelBuilder AddMassTransitOutbox(this ModelBuilder modelBuilder)
    {
        modelBuilder.AddInboxStateEntity(b => b.ToTable("mt_inbox_state"));
        modelBuilder.AddOutboxMessageEntity(b => b.ToTable("mt_outbox_message"));
        modelBuilder.AddOutboxStateEntity(b => b.ToTable("mt_outbox_state"));
        return modelBuilder;
    }
}
