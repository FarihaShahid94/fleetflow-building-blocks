namespace FleetFlow.BuildingBlocks.Outbox;

/// <summary>
/// An event waiting to be published. Written in the same database transaction as the business
/// change that produced it, so the event exists if and only if the change was committed.
/// </summary>
public sealed class OutboxMessage
{
    private OutboxMessage() { }

    public OutboxMessage(Guid id, string type, string topic, string partitionKey, string payload,
        string? correlationId, DateTimeOffset occurredAt)
    {
        Id = id;
        Type = type;
        Topic = topic;
        PartitionKey = partitionKey;
        Payload = payload;
        CorrelationId = correlationId;
        OccurredAt = occurredAt;
    }

    /// <summary>Also the message id consumers use for de-duplication.</summary>
    public Guid Id { get; private set; }
    public string Type { get; private set; } = default!;
    public string Topic { get; private set; } = default!;
    /// <summary>Kafka key. ShipmentId for shipment events so a shipment's events share a partition and stay ordered.</summary>
    public string PartitionKey { get; private set; } = default!;
    public string Payload { get; private set; } = default!;
    public string? CorrelationId { get; private set; }
    public DateTimeOffset OccurredAt { get; private set; }
    public DateTimeOffset? PublishedAt { get; private set; }
    public int Attempts { get; private set; }
    public string? LastError { get; private set; }

    public void MarkPublished(DateTimeOffset at)
    {
        PublishedAt = at;
        LastError = null;
    }

    public void MarkFailed(string error)
    {
        Attempts++;
        LastError = error.Length > 2000 ? error[..2000] : error;
    }
}
