# FleetFlow Building Blocks

Shared libraries for the [FleetFlow](https://github.com/FarihaShahid94/FleetFlow) services, published as NuGet packages.

| Package | What it contains |
|---|---|
| `FleetFlow.SharedKernel` | Dependency-free domain primitives (`IDomainEvent`, `IHasDomainEvents`). Safe to reference from a domain layer. |
| `FleetFlow.Contracts` | Versioned public contracts: Kafka events (`ShipmentCreatedV1`, …), topic and header names, RabbitMQ commands and replies (`ReserveWarehouseCapacityV1`, `ChangeShipmentStatusV1`, …) and queue names. |
| `FleetFlow.BuildingBlocks` | Transactional outbox and `processed_messages` tables for EF Core, the Kafka outbox publisher, an idempotent Kafka consumer base class, RabbitMQ commands through MassTransit 8 with an EF Core inbox/outbox, retries and dead-letter queues, OpenTelemetry/health-check/ProblemDetails host defaults, correlation-ID middleware. |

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
- A topic can carry several contract types: a consumer only handles messages whose `message-type` header is its own message type (override `Accepts` to change that).
- A handler that keeps failing is retried 5 times, then copied to `<topic>.<consumer>.dlq`. Unreadable messages go there at once.
- To replay, start a new consumer group or reset the group's offsets. Idempotency makes it safe.

Both the publisher and the consumer run inside EF Core's execution strategy, so `EnableRetryOnFailure` is supported.

## RabbitMQ commands

Kafka carries facts (things that happened). RabbitMQ carries commands (things one service asks another to do), through MassTransit 8.

```csharp
builder.Services.AddFleetFlowRabbitMq<MyDbContext>(builder.Configuration, x =>
{
    x.AddConsumer<ChangeShipmentStatusConsumer>().Endpoint(e => e.Name = Queues.ShipmentCommands);
});

protected override void OnModelCreating(ModelBuilder b) => b.AddMassTransitOutbox();  // mt_inbox_state, mt_outbox_*
```

```json
"RabbitMq": { "ConnectionString": "amqp://guest:guest@localhost:5672/",
              "RetryIntervals": [ "00:00:00.200", "00:00:01", "00:00:05" ] }
```

- Every consumer runs in MassTransit's EF Core outbox: its database changes, the commands it sends and its inbox row commit together. A redelivered message id is dropped, so a handler runs once per message.
- Code outside a consumer (an endpoint, a Kafka handler, a background job) sends through the bus outbox: the command is stored by that code's own `SaveChanges` and delivered afterwards. Nothing is sent if the transaction rolls back.
- A failing message is retried in process at the configured intervals, then moved to `<queue>_error`: the dead-letter queue.
- A Kafka handler gets its DI scope as `MessageContext.Services`, so it can send commands through the bus outbox in the same transaction as its `processed_messages` row.
- Stay on MassTransit 8: v9 has a commercial licence.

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
