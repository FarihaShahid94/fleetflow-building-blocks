namespace FleetFlow.Contracts.Shipments;

/// <summary>
/// Asks the Shipment service to move a shipment to <paramref name="ToStatus"/> (a ShipmentStatus name).
/// The Shipment service still checks its own transition table, so an illegal request is rejected there.
/// Sent to <see cref="Queues.ShipmentCommands"/>. The result is the normal ShipmentStatusChangedV1 fact on Kafka.
/// </summary>
public sealed record ChangeShipmentStatusV1(Guid ShipmentId, string ToStatus, string? Reason);
