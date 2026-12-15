# FleetFlow Building Blocks

Shared libraries for the [FleetFlow](https://github.com/FarihaShahid94/FleetFlow) services, published as NuGet packages.

| Package | What it contains |
|---|---|
| `FleetFlow.SharedKernel` | Dependency-free domain primitives (`IDomainEvent`, `IHasDomainEvents`). Safe to reference from a domain layer. |
| `FleetFlow.Contracts` | Versioned public event contracts (`ShipmentCreatedV1`, …), Kafka topic names and header names. |
| `FleetFlow.BuildingBlocks` | Transactional outbox and `processed_messages` tables for EF Core, the Kafka outbox publisher, an idempotent Kafka consumer base class, OpenTelemetry/health-check/ProblemDetails host defaults, correlation-ID middleware. |

## Use

```bash
dotnet add package FleetFlow.BuildingBlocks
```

```csharp
builder.AddFleetFlowDefaults("my-service");   // logs, traces, metrics, health checks
app.MapFleetFlowDefaults();                    // /health/live, /health/ready, /metrics, correlation IDs

protected override void OnModelCreating(ModelBuilder b) => b.AddOutboxAndInbox();
```

## Kafka

Publish the outbox:

```csharp
builder.Services.AddFleetFlowKafka(builder.Configuration);              // producer + topic creation
builder.Services.AddOutboxPublisher<MyDbContext>(builder.Configuration);  // background publisher
```

```json
"Kafka":  { "BootstrapServers": "localhost:9092", "ClientId": "my-service",
            "Topics": [ { "Name": "fleetflow.shipment.lifecycle.v1", "Partitions": 12 } ] },
"Outbox": { "BatchSize": 200, "PollInterval": "00:00:00.250" }
```

- One replica publishes at a time (PostgreSQL advisory lock); the others stand by.
- Rows are sent in order per partition key. A failed row holds back the rest of its key until the next batch.
- Delivery is at-least-once, so consumers must be idempotent.

Consume idempotently:

```csharp
public sealed class ShipmentProjection(IServiceScopeFactory scopes, IOptions<KafkaOptions> kafka,
    IProducer<string, string> producer, TimeProvider clock, ILogger<ShipmentProjection> logger)
    : IdempotentKafkaConsumer<MyDbContext, ShipmentStatusChangedV1>(scopes, kafka, producer, clock, logger)
{
    protected override string Topic => Topics.ShipmentLifecycle;
    protected override string ConsumerName => "shipment-projection";

    protected override Task HandleAsync(ShipmentStatusChangedV1 message, MessageContext context, MyDbContext db, CancellationToken ct)
    {
        // change db here; it commits together with the processed_messages row
        return Task.CompletedTask;
    }
}

builder.Services.AddKafkaConsumer<ShipmentProjection>();
```

- Offsets are committed only after the database transaction commits.
- A redelivered message is detected through `processed_messages` and skipped.
- A handler that keeps failing is retried 5 times, then copied to `<topic>.<consumer>.dlq`. Unreadable messages go there at once.
- To replay, start a new consumer group or reset the group's offsets. Idempotency makes it safe.

Both the publisher and the consumer run inside EF Core's execution strategy, so `EnableRetryOnFailure` is supported.

## Versioning

Semantic versioning. Contracts change additively within a major version; a breaking contract change ships as a new contract type (`…V2`) on a new topic.

## Release

Services build these packages from source during development (see each service's `build.sh`), so a release is needed only at milestones.

```bash
git tag v0.2.0
git push origin v0.2.0   # CI builds, tests, packs and publishes to nuget.org (Trusted Publishing)
```

## Build

```bash
dotnet test   # integration tests need Docker (PostgreSQL and Kafka via Testcontainers)
```
