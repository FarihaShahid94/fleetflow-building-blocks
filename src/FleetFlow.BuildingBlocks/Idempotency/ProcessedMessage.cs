namespace FleetFlow.BuildingBlocks.Idempotency;

/// <summary>
/// Records that a consumer has handled a message. Inserted in the same transaction as the
/// consumer's side effects; the composite primary key makes a duplicate delivery fail the insert.
/// </summary>
public sealed class ProcessedMessage
{
    private ProcessedMessage() { }

    public ProcessedMessage(Guid messageId, string consumer, DateTimeOffset processedAt)
    {
        MessageId = messageId;
        Consumer = consumer;
        ProcessedAt = processedAt;
    }

    public Guid MessageId { get; private set; }
    public string Consumer { get; private set; } = default!;
    public DateTimeOffset ProcessedAt { get; private set; }
}
