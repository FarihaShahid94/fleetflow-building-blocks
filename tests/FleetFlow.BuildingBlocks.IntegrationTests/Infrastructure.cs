using Confluent.Kafka;
using Confluent.Kafka.Admin;
using FleetFlow.BuildingBlocks.Kafka;
using FleetFlow.BuildingBlocks.Outbox;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace FleetFlow.BuildingBlocks.IntegrationTests;

/// <summary>A minimal service database: one business table plus the outbox and inbox.</summary>
public sealed class TestDbContext(DbContextOptions<TestDbContext> options) : DbContext(options)
{
    public DbSet<Delivery> Deliveries => Set<Delivery>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Delivery>().HasKey(d => d.Id);
        modelBuilder.AddOutboxAndInbox();
    }
}

public sealed class Delivery
{
    public Guid Id { get; set; }
    public Guid ShipmentId { get; set; }
    public string Note { get; set; } = "";
}

public sealed record TestEvent(Guid ShipmentId, int Number);

/// <summary>One PostgreSQL and one Kafka container shared by all tests in the collection.</summary>
public sealed class MessagingFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:3.9.1").Build();

    public string Bootstrap => _kafka.GetBootstrapAddress();

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());
    }

    public async Task DisposeAsync()
    {
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }

    /// <summary>Builds a service provider wired like a real service, against a fresh database.</summary>
    public async Task<ServiceProvider> CreateServicesAsync(string database)
    {
        var connection = _postgres.GetConnectionString().Replace("Database=postgres", $"Database={database}", StringComparison.Ordinal);
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"] = Bootstrap,
            ["Kafka:ClientId"] = database,
            ["Outbox:BatchSize"] = "50",
        }).Build();

        var services = new ServiceCollection()
            .AddLogging(b => b.SetMinimumLevel(LogLevel.Warning))
            // Retry on, as in the services: catches code that opens transactions outside the execution strategy.
            .AddDbContext<TestDbContext>(o => o.UseNpgsql(connection, npgsql => npgsql.EnableRetryOnFailure(3)))
            .AddFleetFlowKafka(config)
            .AddOutboxPublisher<TestDbContext>(config);
        var provider = services.BuildServiceProvider();

        await using var scope = provider.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<TestDbContext>().Database.EnsureCreatedAsync();
        return provider;
    }

    public async Task CreateTopicAsync(string topic, int partitions = 3)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Bootstrap }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
    }

    /// <summary>Reads up to <paramref name="count"/> messages from the start of a topic.</summary>
    public List<ConsumeResult<string, string>> ReadAll(string topic, int count, TimeSpan? timeout = null)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = Bootstrap,
            GroupId = "reader-" + Guid.NewGuid(),
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        consumer.Subscribe(topic);
        var results = new List<ConsumeResult<string, string>>();
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(20));
        while (results.Count < count && DateTime.UtcNow < deadline)
        {
            var r = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (r?.Message is not null)
            {
                results.Add(r);
            }
        }
        consumer.Close();
        return results;
    }

    public static OutboxMessage Outbox(string topic, Guid key, object payload, DateTimeOffset at) =>
        new(Guid.CreateVersion7(at), payload.GetType().Name, topic, key.ToString(),
            System.Text.Json.JsonSerializer.Serialize(payload, payload.GetType(), new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web)),
            "corr-" + key.ToString("N")[..8], at);
}

[CollectionDefinition(Name)]
public sealed class MessagingCollection : ICollectionFixture<MessagingFixture>
{
    public const string Name = "messaging";
}
