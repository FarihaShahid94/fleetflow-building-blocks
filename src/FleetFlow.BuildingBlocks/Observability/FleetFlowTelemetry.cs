using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace FleetFlow.BuildingBlocks.Observability;

public static class FleetFlowTelemetry
{
    public const string ActivitySourceName = "FleetFlow";
    public const string MeterName = "FleetFlow";

    public static readonly ActivitySource ActivitySource = new(ActivitySourceName);
    public static readonly Meter Meter = new(MeterName);
}
