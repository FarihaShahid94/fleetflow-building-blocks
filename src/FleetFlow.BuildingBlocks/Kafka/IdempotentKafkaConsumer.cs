using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using FleetFlow.BuildingBlocks.Idempotency;
using FleetFlow.BuildingBlocks.Observability;
using FleetFlow.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace FleetFlow.BuildingBlocks.Kafka;

/// <summary>What a handler knows about the message besides its body.</summary>
public sealed record MessageContext(Guid MessageId, string Topic, int Partition, long Offset, string Key, string? CorrelationId)
{
    /// <summary>
    /// The DI scope the handler runs in: the same scope as its DbContext. Resolve scoped services from here,
    /// for example MassTransit's IPublishEndpoint or ISendEndpointProvider, so that commands sent through the
    /// bus outbox commit in the same transaction as the processed_messages row.
    /// </summary>
    public IServiceProvider Services { get; init; } = EmptyServices.Instance;

    /// <summary>The message-type header (the contract name, for example ShipmentCreatedV1), if present.</summary>
    public string? MessageType { get; init; }

    private sealed class EmptyServices : IServiceProvider
    {
        public static readonly EmptyServices Instance = new();
        public object? GetService(Type serviceType) => null;
    }
}

/// <summary>
/// Base class for a Kafka consumer whose side effects happen exactly once, even though Kafka
/// delivers at least once.
///
/// For every message, in one database transaction: check <c>processed_messages</c>, run the handler,
/// insert the <c>(MessageId, Consumer)</c> row, commit. Only then is the Kafka offset committed.
/// - Crash before the database commit: nothing happened; Kafka redelivers; it runs again.
/// - Crash after the database commit but before the offset commit: Kafka redelivers; the row exists; skipped.
/// - Two copies racing: the primary key lets one insert win; the other rolls back and is skipped.
///
/// A handler that keeps failing is retried <see cref="MaxAttempts"/> times, then the message is copied
/// to the dead-letter topic with the error in its headers and the consumer moves on, so one bad
/// message cannot stall its partition forever.
/// </summary>
public abstract partial class IdempotentKafkaConsumer<TDbContext, TMessage> : BackgroundService
    where TDbContext : DbContext
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private static readonly Counter<long> Handled = FleetFlowTelemetry.Meter.CreateCounter<long>("fleetflow.consumer.handled");
    private static readonly Counter<long> Duplicates = FleetFlowTelemetry.Meter.CreateCounter<long>("fleetflow.consumer.duplicates");
    private static readonly Counter<long> DeadLettered = FleetFlowTelemetry.Meter.CreateCounter<long>("fleetflow.consumer.dead_lettered");

    private readonly IServiceScopeFactory _scopes;
    private readonly KafkaOptions _kafka;
    private readonly IProducer<string, string> _producer;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;

    protected IdempotentKafkaConsumer(IServiceScopeFactory scopes, IOptions<KafkaOptions> kafka,
        IProducer<string, string> producer, TimeProvider clock, ILogger logger)
    {
        _scopes = scopes;
        _kafka = kafka.Value;
        _producer = producer;
        _clock = clock;
        _logger = logger;
    }

    /// <summary>The topic to read.</summary>
    protected abstract string Topic { get; }

    /// <summary>
    /// The consumer group, and the name stored in processed_messages. Two consumers with different
    /// names each see every message once; renaming a consumer replays the topic for it.
    /// </summary>
    protected abstract string ConsumerName { get; }

    protected virtual int MaxAttempts => 5;

    /// <summary>
    /// A topic can carry several contract types. By default a consumer handles only messages whose
    /// message-type header is <typeparamref name="TMessage"/>'s name (or that have no header); others are
    /// skipped without touching the database. Override to change that.
    /// </summary>
    protected virtual bool Accepts(MessageContext context) =>
        context.MessageType is null || context.MessageType == typeof(TMessage).Name;

    public string DeadLetterTopic => $"{Topic}.{ConsumerName}.dlq";

    /// <summary>Do the work. Use <paramref name="db"/> for every write so it shares the transaction.</summary>
    protected abstract Task HandleAsync(TMessage message, MessageContext context, TDbContext db, CancellationToken ct);

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        // Confluent's Consume() blocks; run the loop on its own thread so host startup is not held up.
        Task.Factory.StartNew(() => RunAsync(stoppingToken), stoppingToken,
            TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        await EnsureDeadLetterTopicAsync();

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _kafka.BootstrapServers,
            ClientId = $"{_kafka.ClientId}-{ConsumerName}",
            GroupId = ConsumerName,
            EnableAutoCommit = false,               // we commit only after the database commit
            AutoOffsetReset = AutoOffsetReset.Earliest, // a new group starts from the beginning: replay
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        }).Build();
        consumer.Subscribe(Topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<string, string>? result;
            try
            {
                result = consumer.Consume(stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex) when (!ex.Error.IsFatal)
            {
                LogConsumeError(_logger, ex.Error.Reason);
                continue;
            }

            if (result?.Message is null)
            {
                continue;
            }

            await ProcessWithRetriesAsync(result, stoppingToken);
            consumer.Commit(result);
        }

        consumer.Close();
    }

    private async Task ProcessWithRetriesAsync(ConsumeResult<string, string> result, CancellationToken ct)
    {
        var headers = result.Message.Headers;
        var context = new MessageContext(
            Guid.TryParse(Header(headers, EventHeaders.MessageId), out var id) ? id : Guid.Empty,
            result.Topic, result.Partition.Value, result.Offset.Value, result.Message.Key,
            Header(headers, EventHeaders.CorrelationId))
        {
            MessageType = Header(headers, EventHeaders.MessageType),
        };

        if (!Accepts(context))
        {
            return;
        }

        if (context.MessageId == Guid.Empty)
        {
            await DeadLetterAsync(result, "Missing or invalid message-id header.", ct);
            return;
        }

        TMessage? message;
        try
        {
            message = JsonSerializer.Deserialize<TMessage>(result.Message.Value, Json);
        }
        catch (JsonException ex)
        {
            await DeadLetterAsync(result, $"Cannot deserialize: {ex.Message}", ct);
            return;
        }
        if (message is null)
        {
            await DeadLetterAsync(result, "Empty message body.", ct);
            return;
        }

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await ProcessOnceAsync(message, context, ct);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException && attempt < MaxAttempts)
            {
                LogRetry(_logger, ex, context.MessageId, attempt, MaxAttempts);
                await Task.Delay(TimeSpan.FromMilliseconds(100 * Math.Pow(2, attempt)), _clock, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await DeadLetterAsync(result, ex.Message, ct);
                return;
            }
        }
    }

    /// <summary>Runs the handler once inside the idempotency transaction. Returns false for a duplicate.</summary>
    internal async Task<bool> ProcessOnceAsync(TMessage message, MessageContext context, CancellationToken ct)
    {
        await using var scope = _scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        // Run the whole unit inside the execution strategy so EnableRetryOnFailure works with our transaction.
        return await db.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
        {
            db.ChangeTracker.Clear();
            return await ProcessInTransactionAsync(db, message, context with { Services = scope.ServiceProvider }, ct);
        });
    }

    private async Task<bool> ProcessInTransactionAsync(TDbContext db, TMessage message, MessageContext context, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        var seen = await db.Set<ProcessedMessage>()
            .AnyAsync(p => p.MessageId == context.MessageId && p.Consumer == ConsumerName, ct);
        if (seen)
        {
            Duplicates.Add(1, new KeyValuePair<string, object?>("consumer", ConsumerName));
            LogDuplicate(_logger, context.MessageId, ConsumerName);
            return false;
        }

        await HandleAsync(message, context, db, ct);
        db.Set<ProcessedMessage>().Add(new ProcessedMessage(context.MessageId, ConsumerName, _clock.GetUtcNow()));

        try
        {
            await db.SaveChangesAsync(ct);
            await tx.CommitAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            // Another copy of this message committed first. Our transaction rolls back with the scope.
            Duplicates.Add(1, new KeyValuePair<string, object?>("consumer", ConsumerName));
            LogDuplicate(_logger, context.MessageId, ConsumerName);
            return false;
        }

        Handled.Add(1, new KeyValuePair<string, object?>("consumer", ConsumerName));
        return true;
    }

    private async Task DeadLetterAsync(ConsumeResult<string, string> result, string error, CancellationToken ct)
    {
        var headers = new Headers();
        foreach (var h in result.Message.Headers)
        {
            headers.Add(h.Key, h.GetValueBytes());
        }
        headers.Add("dlq-error", Encoding.UTF8.GetBytes(error.Length > 1000 ? error[..1000] : error));
        headers.Add("dlq-source", Encoding.UTF8.GetBytes($"{result.Topic}/{result.Partition.Value}/{result.Offset.Value}"));
        headers.Add("dlq-at", Encoding.UTF8.GetBytes(_clock.GetUtcNow().ToString("O")));

        await _producer.ProduceAsync(DeadLetterTopic,
            new Message<string, string> { Key = result.Message.Key, Value = result.Message.Value, Headers = headers }, ct);
        DeadLettered.Add(1, new KeyValuePair<string, object?>("consumer", ConsumerName));
        LogDeadLettered(_logger, result.Topic, result.Partition.Value, result.Offset.Value, DeadLetterTopic, error);
    }

    private async Task EnsureDeadLetterTopicAsync()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.BootstrapServers }).Build();
        try
        {
            await admin.CreateTopicsAsync([new TopicSpecification { Name = DeadLetterTopic, NumPartitions = 1, ReplicationFactor = 1 }]);
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
        {
        }
    }

    private static string? Header(Headers headers, string name) =>
        headers.TryGetLastBytes(name, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;

    [LoggerMessage(Level = LogLevel.Information, Message = "Skipped duplicate message {MessageId} for {Consumer}")]
    private static partial void LogDuplicate(ILogger logger, Guid messageId, string consumer);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Message {MessageId} failed (attempt {Attempt} of {MaxAttempts}); retrying")]
    private static partial void LogRetry(ILogger logger, Exception exception, Guid messageId, int attempt, int maxAttempts);

    [LoggerMessage(Level = LogLevel.Error, Message = "Dead-lettered {Topic}/{Partition}/{Offset} to {DeadLetterTopic}: {Error}")]
    private static partial void LogDeadLettered(ILogger logger, string topic, int partition, long offset, string deadLetterTopic, string error);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka consume error: {Reason}")]
    private static partial void LogConsumeError(ILogger logger, string reason);
}
