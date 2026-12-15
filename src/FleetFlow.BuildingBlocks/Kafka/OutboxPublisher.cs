using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using Confluent.Kafka;
using FleetFlow.BuildingBlocks.Observability;
using FleetFlow.BuildingBlocks.Outbox;
using FleetFlow.Contracts;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FleetFlow.BuildingBlocks.Kafka;

/// <summary>
/// Moves committed outbox rows to Kafka.
///
/// Guarantees:
/// - At-least-once: a row is marked published only after Kafka acknowledged it. A crash between
///   the two re-publishes the row, so consumers must be idempotent (see <see cref="IdempotentKafkaConsumer{TDbContext,TMessage}"/>).
/// - Per-key order: one instance publishes at a time (PostgreSQL advisory lock), rows are read in
///   commit order, and rows that share a key are sent one after another. If one fails, the rest of
///   that key waits for the next batch instead of overtaking it. Different keys go in parallel.
/// </summary>
public sealed partial class OutboxPublisher<TDbContext> : BackgroundService
    where TDbContext : DbContext
{
    private static readonly Counter<long> Published = FleetFlowTelemetry.Meter.CreateCounter<long>("fleetflow.outbox.published");
    private static readonly Counter<long> Failed = FleetFlowTelemetry.Meter.CreateCounter<long>("fleetflow.outbox.failed");
    private static readonly Histogram<double> Delay = FleetFlowTelemetry.Meter.CreateHistogram<double>(
        "fleetflow.outbox.delay", unit: "ms", description: "Time from the business change to Kafka acknowledging its event.");

    private readonly IServiceScopeFactory _scopes;
    private readonly IProducer<string, string> _producer;
    private readonly OutboxPublisherOptions _options;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;
    private readonly long _lockKey;

    public OutboxPublisher(IServiceScopeFactory scopes, IProducer<string, string> producer,
        IOptions<OutboxPublisherOptions> options, TimeProvider clock, ILogger<OutboxPublisher<TDbContext>> logger)
    {
        _scopes = scopes;
        _producer = producer;
        _options = options.Value;
        _clock = clock;
        _logger = logger;
        // Stable per DbContext type, so each service's publishers share one lock.
        _lockKey = StableHash("fleetflow-outbox:" + typeof(TDbContext).FullName);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var failures = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            BatchResult result;
            try
            {
                result = await PublishBatchAsync(stoppingToken);
                failures = result.Failed > 0 ? failures + 1 : 0;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (ex is DbUpdateException or Npgsql.NpgsqlException or InvalidOperationException or TimeoutException)
            {
                LogBatchError(_logger, ex);
                failures++;
                result = default;
            }

            var wait = failures > 0
                ? TimeSpan.FromMilliseconds(Math.Min(_options.MaxBackoff.TotalMilliseconds, 250 * Math.Pow(2, Math.Min(failures, 10))))
                : result.Read >= _options.BatchSize ? TimeSpan.Zero : _options.PollInterval;
            if (wait > TimeSpan.Zero)
            {
                try
                {
                    await Task.Delay(wait, _clock, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }

    /// <summary>Publishes one batch. Public so tests can drive the publisher step by step.</summary>
    public async Task<BatchResult> PublishBatchAsync(CancellationToken ct)
    {
        await using var scope = _scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        // A retrying execution strategy (EnableRetryOnFailure) refuses user-opened transactions
        // unless the whole unit runs inside it. A retry may re-send rows; consumers are idempotent.
        return await db.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
        {
            db.ChangeTracker.Clear();
            return await PublishBatchCoreAsync(db, ct);
        });
    }

    private async Task<BatchResult> PublishBatchCoreAsync(TDbContext db, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        // Transaction-scoped advisory lock: released automatically at commit/rollback or if the
        // process dies. A second instance simply finds the lock taken and skips this round.
        var gotLock = await db.Database
            .SqlQuery<bool>($"SELECT pg_try_advisory_xact_lock({_lockKey}) AS \"Value\"")
            .SingleAsync(ct);
        if (!gotLock)
        {
            return default;
        }

        var batch = await db.Set<OutboxMessage>()
            .Where(m => m.PublishedAt == null)
            .OrderBy(m => m.OccurredAt).ThenBy(m => m.Id)
            .Take(_options.BatchSize)
            .ToListAsync(ct);
        if (batch.Count == 0)
        {
            return default;
        }

        var failed = 0;
        await Task.WhenAll(batch.GroupBy(m => (m.Topic, m.PartitionKey)).Select(async group =>
        {
            foreach (var message in group)
            {
                try
                {
                    await _producer.ProduceAsync(message.Topic, ToKafka(message), ct);
                    var now = _clock.GetUtcNow();
                    message.MarkPublished(now);
                    Published.Add(1, new KeyValuePair<string, object?>("topic", message.Topic));
                    Delay.Record((now - message.OccurredAt).TotalMilliseconds, new KeyValuePair<string, object?>("topic", message.Topic));
                }
                catch (ProduceException<string, string> ex)
                {
                    message.MarkFailed(ex.Error.Reason);
                    Interlocked.Increment(ref failed);
                    Failed.Add(1, new KeyValuePair<string, object?>("topic", message.Topic));
                    LogProduceFailed(_logger, message.Id, message.Topic, ex.Error.Reason);
                    return; // keep this key's remaining messages for the next batch, in order
                }
            }
        }));

        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        return new BatchResult(batch.Count, failed);
    }

    private static Message<string, string> ToKafka(OutboxMessage m)
    {
        var headers = new Headers
        {
            { EventHeaders.MessageId, Encoding.UTF8.GetBytes(m.Id.ToString()) },
            { EventHeaders.MessageType, Encoding.UTF8.GetBytes(m.Type) },
            { EventHeaders.OccurredAt, Encoding.UTF8.GetBytes(m.OccurredAt.ToString("O")) },
        };
        if (m.CorrelationId is { } correlationId)
        {
            headers.Add(EventHeaders.CorrelationId, Encoding.UTF8.GetBytes(correlationId));
        }
        if (Activity.Current is { } activity)
        {
            headers.Add("traceparent", Encoding.UTF8.GetBytes(activity.Id!));
        }
        return new Message<string, string> { Key = m.PartitionKey, Value = m.Payload, Headers = headers };
    }

    private static long StableHash(string value)
    {
        // FNV-1a: string.GetHashCode is randomised per process, which would give each instance a different lock.
        unchecked
        {
            var hash = (long)14695981039346656037UL;
            foreach (var c in value)
            {
                hash = (hash ^ c) * 1099511628211L;
            }
            return hash;
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Outbox message {MessageId} to {Topic} failed: {Reason}")]
    private static partial void LogProduceFailed(ILogger logger, Guid messageId, string topic, string reason);

    [LoggerMessage(Level = LogLevel.Error, Message = "Outbox batch failed; backing off")]
    private static partial void LogBatchError(ILogger logger, Exception exception);
}

public readonly record struct BatchResult(int Read, int Failed);
