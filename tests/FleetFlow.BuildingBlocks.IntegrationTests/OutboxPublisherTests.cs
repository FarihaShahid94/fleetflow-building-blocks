using System.Text;
using FleetFlow.BuildingBlocks.Kafka;
using FleetFlow.BuildingBlocks.Outbox;
using FleetFlow.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace FleetFlow.BuildingBlocks.IntegrationTests;

[Collection(MessagingCollection.Name)]
public class OutboxPublisherTests(MessagingFixture fx)
{
    private static string NewName(string prefix) => $"{prefix}_{Guid.NewGuid():N}"[..30];

    private static async Task AddOutboxAsync(ServiceProvider sp, IEnumerable<OutboxMessage> messages)
    {
        await using var scope = sp.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TestDbContext>();
        db.AddRange(messages);
        await db.SaveChangesAsync();
    }

    private static async Task<List<OutboxMessage>> OutboxAsync(ServiceProvider sp)
    {
        await using var scope = sp.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<TestDbContext>().Set<OutboxMessage>().AsNoTracking().ToListAsync();
    }

    [Fact]
    public async Task Publishes_pending_rows_with_key_and_headers_then_marks_them_published()
    {
        var topic = NewName("t");
        await fx.CreateTopicAsync(topic);
        await using var sp = await fx.CreateServicesAsync(NewName("db"));
        var shipment = Guid.NewGuid();
        var row = MessagingFixture.Outbox(topic, shipment, new TestEvent(shipment, 1), DateTimeOffset.UtcNow);
        await AddOutboxAsync(sp, [row]);

        var result = await sp.GetRequiredService<OutboxPublisher<TestDbContext>>().PublishBatchAsync(default);

        result.ShouldBe(new BatchResult(1, 0));
        var message = fx.ReadAll(topic, 1).ShouldHaveSingleItem().Message;
        message.Key.ShouldBe(shipment.ToString());
        Encoding.UTF8.GetString(message.Headers.GetLastBytes(EventHeaders.MessageId)).ShouldBe(row.Id.ToString());
        Encoding.UTF8.GetString(message.Headers.GetLastBytes(EventHeaders.MessageType)).ShouldBe(nameof(TestEvent));
        Encoding.UTF8.GetString(message.Headers.GetLastBytes(EventHeaders.CorrelationId)).ShouldBe(row.CorrelationId);
        (await OutboxAsync(sp)).ShouldHaveSingleItem().PublishedAt.ShouldNotBeNull();
    }

    [Fact]
    public async Task Keeps_per_key_order_across_many_keys_and_batches()
    {
        var topic = NewName("t");
        await fx.CreateTopicAsync(topic, partitions: 6);
        await using var sp = await fx.CreateServicesAsync(NewName("db"));
        var keys = Enumerable.Range(0, 8).Select(_ => Guid.NewGuid()).ToList();
        var start = DateTimeOffset.UtcNow;
        // 8 shipments x 25 events, interleaved, across 4 batches of 50.
        var rows = Enumerable.Range(0, 25).SelectMany(n => keys.Select((k, i) =>
            MessagingFixture.Outbox(topic, k, new TestEvent(k, n), start.AddTicks(n * 100 + i)))).ToList();
        await AddOutboxAsync(sp, rows);
        var publisher = sp.GetRequiredService<OutboxPublisher<TestDbContext>>();

        while ((await publisher.PublishBatchAsync(default)).Read > 0) { }

        var received = fx.ReadAll(topic, rows.Count);
        received.Count.ShouldBe(rows.Count);
        foreach (var group in received.GroupBy(r => r.Message.Key))
        {
            var numbers = group.OrderBy(r => r.Offset.Value)
                .Select(r => System.Text.Json.JsonSerializer.Deserialize<TestEvent>(r.Message.Value,
                    new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web))!.Number);
            numbers.ShouldBe(Enumerable.Range(0, 25), $"events for {group.Key} arrived out of order");
            group.Select(r => r.Partition.Value).Distinct().ShouldHaveSingleItem(); // one key, one partition
        }
    }

    [Fact]
    public async Task Two_publisher_instances_never_publish_the_same_row_twice()
    {
        var topic = NewName("t");
        await fx.CreateTopicAsync(topic);
        var database = NewName("db");
        await using var a = await fx.CreateServicesAsync(database);
        await using var b = await fx.CreateServicesAsync(database);
        var rows = Enumerable.Range(0, 200).Select(n =>
        {
            var k = Guid.NewGuid();
            return MessagingFixture.Outbox(topic, k, new TestEvent(k, n), DateTimeOffset.UtcNow.AddTicks(n));
        }).ToList();
        await AddOutboxAsync(a, rows);

        // Two "pods" race. The advisory lock lets only one work at a time.
        async Task Drain(ServiceProvider sp)
        {
            var publisher = sp.GetRequiredService<OutboxPublisher<TestDbContext>>();
            for (var i = 0; i < 20; i++)
            {
                await publisher.PublishBatchAsync(default);
            }
        }
        await Task.WhenAll(Drain(a), Drain(b));

        var received = fx.ReadAll(topic, rows.Count + 10, TimeSpan.FromSeconds(10));
        received.Count.ShouldBe(rows.Count);
        received.Select(r => Encoding.UTF8.GetString(r.Message.Headers.GetLastBytes(EventHeaders.MessageId)))
            .Distinct().Count().ShouldBe(rows.Count);
        (await OutboxAsync(a)).ShouldAllBe(m => m.PublishedAt != null);
    }

    [Fact]
    public async Task Failed_rows_stay_pending_and_record_the_error()
    {
        // The topic does not exist and the broker is set not to auto-create it, so Kafka rejects the write.
        await using var sp = await fx.CreateServicesAsync(NewName("db"));
        var k = Guid.NewGuid();
        await AddOutboxAsync(sp, [MessagingFixture.Outbox("", k, new TestEvent(k, 1), DateTimeOffset.UtcNow)]);

        var result = await sp.GetRequiredService<OutboxPublisher<TestDbContext>>().PublishBatchAsync(default);

        result.Failed.ShouldBe(1);
        var row = (await OutboxAsync(sp)).ShouldHaveSingleItem();
        row.PublishedAt.ShouldBeNull();
        row.Attempts.ShouldBe(1);
        row.LastError.ShouldNotBeNullOrWhiteSpace();
    }
}
