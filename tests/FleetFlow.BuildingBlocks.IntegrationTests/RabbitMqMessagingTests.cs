using FleetFlow.BuildingBlocks.Messaging;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;

namespace FleetFlow.BuildingBlocks.IntegrationTests;

public sealed class CommandDbContext(DbContextOptions<CommandDbContext> options) : DbContext(options)
{
    public DbSet<Delivery> Deliveries => Set<Delivery>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Delivery>().HasKey(d => d.Id);
        modelBuilder.AddMassTransitOutbox();
    }
}

public sealed record RecordDelivery(Guid ShipmentId, string Note);

/// <summary>Writes a Delivery row; throws when the note says so.</summary>
public sealed class RecordDeliveryConsumer(CommandDbContext db) : IConsumer<RecordDelivery>
{
    public const string Queue = "test.record-delivery";

    public async Task Consume(ConsumeContext<RecordDelivery> context)
    {
        if (context.Message.Note == "boom")
        {
            throw new InvalidOperationException("boom");
        }
        db.Deliveries.Add(new Delivery { Id = Guid.NewGuid(), ShipmentId = context.Message.ShipmentId, Note = context.Message.Note });
        await db.SaveChangesAsync(context.CancellationToken);
    }
}

/// <summary>Reads the dead-letter queue of RecordDeliveryConsumer.</summary>
public sealed class DeadLetterSpy : IConsumer<RecordDelivery>
{
    public static readonly System.Collections.Concurrent.ConcurrentBag<Guid> Seen = [];

    public Task Consume(ConsumeContext<RecordDelivery> context)
    {
        Seen.Add(context.Message.ShipmentId);
        return Task.CompletedTask;
    }
}

public sealed class RabbitMqMessagingTests : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-management-alpine").Build();
    private IHost _host = default!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());

        var builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["RabbitMq:ConnectionString"] = _rabbit.GetConnectionString(),
            ["RabbitMq:RetryIntervals:0"] = "00:00:00.050",
            ["RabbitMq:RetryIntervals:1"] = "00:00:00.050",
            ["RabbitMq:OutboxQueryDelay"] = "00:00:00.200",
        });
        builder.Services.AddDbContext<CommandDbContext>(o =>
            o.UseNpgsql(_postgres.GetConnectionString(), npgsql => npgsql.EnableRetryOnFailure(3)));
        builder.Services.AddFleetFlowRabbitMq<CommandDbContext>(builder.Configuration, x =>
        {
            x.AddConsumer<RecordDeliveryConsumer>().Endpoint(e => e.Name = RecordDeliveryConsumer.Queue);
            x.AddConsumer<DeadLetterSpy>().Endpoint(e => e.Name = RecordDeliveryConsumer.Queue + "_error");
        });
        _host = builder.Build();

        await using (var scope = _host.Services.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<CommandDbContext>().Database.EnsureCreatedAsync();
        }
        await _host.StartAsync();
    }

    public async Task DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
        await _rabbit.DisposeAsync();
        await _postgres.DisposeAsync();
    }

    [Fact]
    public async Task Bus_outbox_sends_only_after_SaveChanges()
    {
        var saved = Guid.NewGuid();
        var discarded = Guid.NewGuid();

        await using (var scope = _host.Services.CreateAsyncScope())
        {
            // Sent but never saved: the outbox row is thrown away with the DbContext, so nothing is delivered.
            var send = await scope.ServiceProvider.GetRequiredService<ISendEndpointProvider>()
                .GetSendEndpoint(RabbitMqServiceCollectionExtensions.QueueAddress(RecordDeliveryConsumer.Queue));
            await send.Send(new RecordDelivery(discarded, "not saved"));
        }

        await using (var scope = _host.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<CommandDbContext>();
            var send = await scope.ServiceProvider.GetRequiredService<ISendEndpointProvider>()
                .GetSendEndpoint(RabbitMqServiceCollectionExtensions.QueueAddress(RecordDeliveryConsumer.Queue));
            await send.Send(new RecordDelivery(saved, "saved"));
            (await db.Set<MassTransit.EntityFrameworkCoreIntegration.OutboxMessage>().CountAsync()).ShouldBe(0);
            await db.SaveChangesAsync();
        }

        await Eventually(async db => await db.Deliveries.AnyAsync(d => d.ShipmentId == saved));
        await Task.Delay(1000);
        await using var check = _host.Services.CreateAsyncScope();
        (await check.ServiceProvider.GetRequiredService<CommandDbContext>().Deliveries.AnyAsync(d => d.ShipmentId == discarded)).ShouldBeFalse();
    }

    [Fact]
    public async Task Duplicate_message_id_is_handled_once()
    {
        var shipmentId = Guid.NewGuid();
        var messageId = NewId.NextGuid();
        var bus = _host.Services.GetRequiredService<IBus>();
        var endpoint = await bus.GetSendEndpoint(RabbitMqServiceCollectionExtensions.QueueAddress(RecordDeliveryConsumer.Queue));

        await endpoint.Send(new RecordDelivery(shipmentId, "first"), c => c.MessageId = messageId);
        await endpoint.Send(new RecordDelivery(shipmentId, "copy"), c => c.MessageId = messageId);

        await Eventually(async db => await db.Deliveries.AnyAsync(d => d.ShipmentId == shipmentId));
        await Task.Delay(1500);
        await using var scope = _host.Services.CreateAsyncScope();
        (await scope.ServiceProvider.GetRequiredService<CommandDbContext>().Deliveries.CountAsync(d => d.ShipmentId == shipmentId)).ShouldBe(1);
    }

    [Fact]
    public async Task Failing_message_is_retried_then_dead_lettered()
    {
        var shipmentId = Guid.NewGuid();
        var bus = _host.Services.GetRequiredService<IBus>();
        var endpoint = await bus.GetSendEndpoint(RabbitMqServiceCollectionExtensions.QueueAddress(RecordDeliveryConsumer.Queue));

        await endpoint.Send(new RecordDelivery(shipmentId, "boom"));

        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (!DeadLetterSpy.Seen.Contains(shipmentId) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(200);
        }
        DeadLetterSpy.Seen.ShouldContain(shipmentId);
    }

    private async Task Eventually(Func<CommandDbContext, Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < deadline)
        {
            await using var scope = _host.Services.CreateAsyncScope();
            if (await condition(scope.ServiceProvider.GetRequiredService<CommandDbContext>()))
            {
                return;
            }
            await Task.Delay(200);
        }
        throw new TimeoutException("Condition not met within 20 seconds.");
    }
}
