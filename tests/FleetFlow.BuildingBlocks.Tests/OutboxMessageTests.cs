using FleetFlow.BuildingBlocks.Outbox;

namespace FleetFlow.BuildingBlocks.Tests;

public class OutboxMessageTests
{
    private static OutboxMessage NewMessage() =>
        new(Guid.NewGuid(), "ShipmentCreatedV1", "topic", "key", "{}", "corr", DateTimeOffset.UtcNow);

    [Fact]
    public void New_message_is_unpublished_with_no_attempts()
    {
        var message = NewMessage();

        message.PublishedAt.ShouldBeNull();
        message.Attempts.ShouldBe(0);
    }

    [Fact]
    public void MarkFailed_counts_attempts_and_truncates_long_errors()
    {
        var message = NewMessage();

        message.MarkFailed("first");
        message.MarkFailed(new string('x', 5000));

        message.Attempts.ShouldBe(2);
        message.LastError!.Length.ShouldBe(2000);
    }

    [Fact]
    public void MarkPublished_clears_the_last_error()
    {
        var message = NewMessage();
        message.MarkFailed("broker down");
        var at = DateTimeOffset.UtcNow;

        message.MarkPublished(at);

        message.PublishedAt.ShouldBe(at);
        message.LastError.ShouldBeNull();
    }
}
