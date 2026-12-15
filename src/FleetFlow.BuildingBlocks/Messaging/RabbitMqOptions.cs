namespace FleetFlow.BuildingBlocks.Messaging;

public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMq";

    /// <summary>AMQP URI, for example amqp://guest:guest@localhost:5672/.</summary>
    public string ConnectionString { get; set; } = "amqp://guest:guest@localhost:5672/";

    /// <summary>
    /// In-process retry delays for a failing consumer. After the last one the message moves to the
    /// queue's "_error" queue (the dead-letter queue) with the exception in its headers.
    /// </summary>
    public IReadOnlyList<TimeSpan> RetryIntervals { get; set; } =
        [TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5)];

    /// <summary>How often the bus outbox checks for messages left behind (for example after a crash).</summary>
    public TimeSpan OutboxQueryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>How long received message ids are kept to drop duplicates (the inbox).</summary>
    public TimeSpan DuplicateDetectionWindow { get; set; } = TimeSpan.FromDays(1);
}
