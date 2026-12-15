# FleetFlow Building Blocks: notes for Claude

- Published to nuget.org as FleetFlow.SharedKernel, FleetFlow.Contracts and FleetFlow.BuildingBlocks. Release by pushing a `vX.Y.Z` tag, only at milestones: services build these packages from source via their `build.sh` and `building-blocks.ref`. CI uses nuget.org Trusted Publishing (no API key); it needs the `NUGET_USER` repo variable.
- SharedKernel must stay dependency-free, because service domain layers reference it.
- Contracts change additively. A breaking change becomes a new `…V2` type on a new topic.
- Stay on open-source licences (no MassTransit 9 or FluentAssertions 8).
