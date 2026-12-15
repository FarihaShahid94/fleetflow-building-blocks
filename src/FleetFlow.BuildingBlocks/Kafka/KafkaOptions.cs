namespace FleetFlow.BuildingBlocks.Kafka;

/// <summary>Connection settings, bound from the "Kafka" configuration section.</summary>
public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>Identifies this service in broker logs and metrics.</summary>
    public string ClientId { get; set; } = "fleetflow";

    /// <summary>Topics this service creates at startup if they are missing (auto-create is off in the cluster).</summary>
    public List<TopicSpec> Topics { get; set; } = [];
}

public sealed class TopicSpec
{
    public string Name { get; set; } = "";
    public int Partitions { get; set; } = 12;
    public short ReplicationFactor { get; set; } = 1;
}

/// <summary>How the outbox publisher polls and batches.</summary>
public sealed class OutboxPublisherOptions
{
    public const string SectionName = "Outbox";

    public int BatchSize { get; set; } = 200;

    /// <summary>How long to wait when the outbox is empty. A full batch is followed immediately by the next.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Upper bound for the back-off after a failed batch.</summary>
    public TimeSpan MaxBackoff { get; set; } = TimeSpan.FromSeconds(30);
}
