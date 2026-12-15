using FleetFlow.Contracts.Shipments;

namespace FleetFlow.Contracts.Fleet;

// Sent to Queues.FleetCommands. Replies go to the sender's response address.
// Handlers must be idempotent per ShipmentId: the saga resends a command after a timeout.

/// <summary>Plan a route from the reserving warehouse to the destination. Routing is owned by Fleet.</summary>
public sealed record AssignRouteV1(Guid ShipmentId, Guid WarehouseId, AddressV1 Destination);

/// <summary>Reply: a route is planned.</summary>
public sealed record RouteAssignedV1(Guid ShipmentId, Guid RouteId, decimal DistanceKm);

/// <summary>Reply: no route is possible. Not retried by the saga.</summary>
public sealed record RouteAssignmentFailedV1(Guid ShipmentId, string Reason);

/// <summary>Compensation: drop the planned route. Fire and forget; must be idempotent.</summary>
public sealed record ReleaseRouteV1(Guid ShipmentId, Guid RouteId, string Reason);

/// <summary>Assign a driver and vehicle that can carry the shipment on the route.</summary>
public sealed record AssignDriverV1(Guid ShipmentId, Guid RouteId, decimal WeightKg);

/// <summary>Reply: a driver and vehicle are assigned.</summary>
public sealed record DriverAssignedV1(Guid ShipmentId, Guid AssignmentId, Guid DriverId, Guid VehicleId);

/// <summary>Reply: no driver is available. Not retried by the saga.</summary>
public sealed record DriverAssignmentFailedV1(Guid ShipmentId, string Reason);

/// <summary>Compensation: free the driver and vehicle. Fire and forget; must be idempotent.</summary>
public sealed record ReleaseDriverV1(Guid ShipmentId, Guid AssignmentId, string Reason);
