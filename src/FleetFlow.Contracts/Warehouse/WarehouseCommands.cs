using FleetFlow.Contracts.Shipments;

namespace FleetFlow.Contracts.Warehouse;

// Sent to Queues.WarehouseCommands. Replies go to the sender's response address.
// Handlers must be idempotent per ShipmentId: the saga resends a command after a timeout.

/// <summary>Reserve space for a shipment in a warehouse near its origin.</summary>
public sealed record ReserveWarehouseCapacityV1(Guid ShipmentId, AddressV1 Origin, decimal WeightKg);

/// <summary>Reply: space is reserved.</summary>
public sealed record WarehouseCapacityReservedV1(Guid ShipmentId, Guid ReservationId, Guid WarehouseId);

/// <summary>Reply: no warehouse can take the shipment. Not retried by the saga.</summary>
public sealed record WarehouseReservationFailedV1(Guid ShipmentId, string Reason);

/// <summary>Compensation: give the reserved space back. Fire and forget; must be idempotent.</summary>
public sealed record ReleaseWarehouseCapacityV1(Guid ShipmentId, Guid ReservationId, string Reason);
