# FleetFlow Building Blocks

Shared libraries for the [FleetFlow](https://github.com/FarihaShahid94/FleetFlow) services, published as NuGet packages.

| Package | What it contains |
|---|---|
| `FleetFlow.SharedKernel` | Dependency-free domain primitives (`IDomainEvent`, `IHasDomainEvents`). Safe to reference from a domain layer. |
| `FleetFlow.Contracts` | Versioned public event contracts (`ShipmentCreatedV1`, …), Kafka topic names and header names. |
| `FleetFlow.BuildingBlocks` | Transactional outbox and `processed_messages` tables for EF Core, OpenTelemetry/health-check/ProblemDetails host defaults, correlation-ID middleware. |

## Use

```bash
dotnet add package FleetFlow.BuildingBlocks
```

```csharp
builder.AddFleetFlowDefaults("my-service");   // logs, traces, metrics, health checks
app.MapFleetFlowDefaults();                    // /health/live, /health/ready, /metrics, correlation IDs

protected override void OnModelCreating(ModelBuilder b) => b.AddOutboxAndInbox();
```

## Versioning

Semantic versioning. Contracts change additively within a major version; a breaking contract change ships as a new contract type (`…V2`) on a new topic.

## Release

```bash
git tag v0.1.0
git push origin v0.1.0   # CI builds, tests, packs and publishes to nuget.org (Trusted Publishing)
```

## Build

```bash
dotnet test
```
