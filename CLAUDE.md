# FleetFlow Building Blocks: notes for Claude

- Published to nuget.org as FleetFlow.SharedKernel, FleetFlow.Contracts and FleetFlow.BuildingBlocks. Release by pushing a `vX.Y.Z` tag. CI needs the `NUGET_API_KEY` secret.
- SharedKernel must stay dependency-free, because service domain layers reference it.
- Contracts change additively. A breaking change becomes a new `…V2` type on a new topic.
- Stay on open-source licences (no MassTransit 9 or FluentAssertions 8).
