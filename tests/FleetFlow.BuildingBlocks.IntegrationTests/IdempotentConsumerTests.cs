using System.Text;
using Confluent.Kafka;
using FleetFlow.BuildingBlocks.Idempotency;
using FleetFlow.BuildingBlocks.Kafka;
using FleetFlow.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FleetFlow.BuildingBlocks.IntegrationTests;

/// <summary>Records a Delivery row per event; fails on demand.</summary>
public sealed class DeliveryRecorder(IServiceScopeFactory scopes, IOptions<KafkaOptions> kafka,
    IProducer<string, string> producer, TimeProvider clock, ILogger<DeliveryRecorder> logger)
    : IdempotentKafkaConsumer<TestDbContext, TestEvent>(scopes, kafka, producer, clock, logger)
{
    public static string TopicName { get; set; } = "";
    public static Func<TestEvent, bool> FailWhen { get; set; } = _ => false;

    protected override string Topic => TopicName;
    protected override string ConsumerName => "delivery-recorder";
    protected override int MaxAttempts => 2;

    protected override Task HandleAsync(TestEvent message, MessageContext context, TestDbContext db, CancellationToken ct)
    {
        if (FailWhen(message))
        {
            throw new InvalidOperationException($"boom {message.Number}");
        }
        db.Deliveries.Add(new Delivery { Id = Guid.NewGuid(), ShipmentId = message.ShipmentId, Note = $"#{message.Number}" });
        return Task.CompletedTask;
    }

    public Task<bool> ProcessForTestAsync(TestEvent message, Guid messageId) =>
        ProcessOnceAsync(message, new MessageContext(messageId, Topic, 0, 0, message.ShipmentId.ToString(), null), default);
}

[Collection(MessagingCollection.Name)]
public class IdempotentConsumerTests(MessagingFixture fx)
{
    private static string NewName(string prefix) => $"{prefix}_{Guid.NewGuid():N}"[..30];

    private static async Task<ServiceProvider> ServicesAsync(MessagingFixture fx)
    {
        var sp = await fx.CreateServicesAsync(NewName("db"));
        return sp;
    }

    private static DeliveryRecorder Recorder(ServiceProvider sp) => ActivatorUtilities.CreateInstance<DeliveryRecorder>(sp);

    private static async Task<int> CountAsync<T>(ServiceProvider sp) where T : class
    {
        await using var scope = sp.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<TestDbContext>().Set<T>().CountAsync();
    }

    [Fact]
    public async Task Same_message_processed_twice_has_its_effect_once()
    {
        await using var sp = await ServicesAsync(fx);
        var recorder = Recorder(sp);
        var evt = new TestEvent(Guid.NewGuid(), 1);
        var id = Guid.NewGuid();

        (await recorder.ProcessForTestAsync(evt, id)).ShouldBeTrue();
        (await recorder.ProcessForTestAsync(evt, id)).ShouldBeFalse();

        (await CountAsync<Delivery>(sp)).ShouldBe(1);
        (await CountAsync<ProcessedMessage>(sp)).ShouldBe(1);
    }

    [Fact]
    public async Task Concurrent_copies_of_one_message_have_their_effect_once()
    {
        await using var sp = await ServicesAsync(fx);
        var recorder = Recorder(sp);
        var evt = new TestEvent(Guid.NewGuid(), 1);
        var id = Guid.NewGuid();

        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => recorder.ProcessForTestAsync(evt, id)));

        results.Count(r => r).ShouldBe(1);
        (await CountAsync<Delivery>(sp)).ShouldBe(1);
    }

    [Fact]
    public async Task Failed_handler_rolls_back_its_writes_and_the_processed_marker()
    {
        await using var sp = await ServicesAsync(fx);
        var recorder = Recorder(sp);
        DeliveryRecorder.FailWhen = e => e.Number == 13;
        try
        {
            await Should.ThrowAsync<InvalidOperationException>(() => recorder.ProcessForTestAsync(new TestEvent(Guid.NewGuid(), 13), Guid.NewGuid()));
        }
        finally
        {
            DeliveryRecorder.FailWhen = _ => false;
        }

        (await CountAsync<Delivery>(sp)).ShouldBe(0);
        (await CountAsync<ProcessedMessage>(sp)).ShouldBe(0); // so a redelivery will try again
    }

    [Fact]
    public async Task End_to_end_duplicates_are_skipped_and_a_poison_message_goes_to_the_dead_letter_topic()
    {
        var topic = NewName("t");
        await fx.CreateTopicAsync(topic, partitions: 1);
        await using var sp = await ServicesAsync(fx);
        DeliveryRecorder.TopicName = topic;
        DeliveryRecorder.FailWhen = e => e.Number == 2;
        var producer = sp.GetRequiredService<IProducer<string, string>>();
        var shipment = Guid.NewGuid();

        async Task Send(int number, Guid messageId) => await producer.ProduceAsync(topic, new Message<string, string>
        {
            Key = shipment.ToString(),
            Value = $$"""{"shipmentId":"{{shipment}}","number":{{number}}}""",
            Headers = new Headers { { EventHeaders.MessageId, Encoding.UTF8.GetBytes(messageId.ToString()) } },
        });

        var first = Guid.NewGuid();
        await Send(1, first);
        await Send(1, first);            // duplicate delivery of the same event
        await Send(2, Guid.NewGuid());   // poison: handler always throws
        await Send(3, Guid.NewGuid());   // must still be processed after the poison message
        await producer.ProduceAsync(topic, new Message<string, string> { Key = "x", Value = "not json" });
        // Same topic, another contract type: skipped, neither handled nor dead-lettered.
        await producer.ProduceAsync(topic, new Message<string, string>
        {
            Key = shipment.ToString(),
            Value = $$"""{"shipmentId":"{{shipment}}","number":4}""",
            Headers = new Headers
            {
                { EventHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) },
                { EventHeaders.MessageType, Encoding.UTF8.GetBytes("SomeOtherEventV1") },
            },
        });
        await Send(5, Guid.NewGuid());   // after the skipped one, so we know it was passed

        var recorder = Recorder(sp);
        using var cts = new CancellationTokenSource();
        await recorder.StartAsync(cts.Token);
        try
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (await CountAsync<Delivery>(sp) < 3 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(200);
            }
            var dlq = fx.ReadAll(recorder.DeadLetterTopic, 2);

            (await CountAsync<Delivery>(sp)).ShouldBe(3); // #1 once, #3 once, #5 once; #4 skipped by type
            dlq.Count.ShouldBe(2);                        // the poison event and the unparseable one
            Encoding.UTF8.GetString(dlq[0].Message.Headers.GetLastBytes("dlq-error")).ShouldContain("boom 2");
        }
        finally
        {
            DeliveryRecorder.FailWhen = _ => false;
            await cts.CancelAsync();
            await recorder.StopAsync(default);
        }
    }
}
