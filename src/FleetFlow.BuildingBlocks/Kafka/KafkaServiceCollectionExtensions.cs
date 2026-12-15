using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace FleetFlow.BuildingBlocks.Kafka;

public static class KafkaServiceCollectionExtensions
{
    /// <summary>
    /// Registers Kafka settings, the topic initializer and one shared idempotent producer
    /// (Kafka de-duplicates its own retries, and with acks=all nothing is acknowledged until replicated).
    /// </summary>
    public static IServiceCollection AddFleetFlowKafka(this IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<KafkaOptions>(configuration.GetSection(KafkaOptions.SectionName));
        services.TryAddSingleton(TimeProvider.System);
        services.AddHostedService<KafkaTopicInitializer>();
        services.TryAddSingleton(sp =>
        {
            var kafka = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
            return new ProducerBuilder<string, string>(new ProducerConfig
            {
                BootstrapServers = kafka.BootstrapServers,
                ClientId = kafka.ClientId,
                EnableIdempotence = true,
                Acks = Acks.All,
                LingerMs = 5,
                CompressionType = CompressionType.Lz4,
                MessageTimeoutMs = 30_000,
            }).Build();
        });
        return services;
    }

    /// <summary>Publishes this service's outbox to Kafka in the background.</summary>
    public static IServiceCollection AddOutboxPublisher<TDbContext>(this IServiceCollection services, IConfiguration configuration)
        where TDbContext : DbContext
    {
        services.Configure<OutboxPublisherOptions>(configuration.GetSection(OutboxPublisherOptions.SectionName));
        services.AddSingleton<OutboxPublisher<TDbContext>>();
        services.AddHostedService(sp => sp.GetRequiredService<OutboxPublisher<TDbContext>>());
        return services;
    }

    /// <summary>Runs an idempotent consumer in the background.</summary>
    public static IServiceCollection AddKafkaConsumer<TConsumer>(this IServiceCollection services)
        where TConsumer : class, Microsoft.Extensions.Hosting.IHostedService
    {
        services.AddSingleton<TConsumer>();
        services.AddHostedService(sp => sp.GetRequiredService<TConsumer>());
        return services;
    }
}
