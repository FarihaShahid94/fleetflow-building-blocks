namespace FleetFlow.Contracts;

/// <summary>
/// RabbitMQ queue names for commands. A command has exactly one owner, so it is sent to that owner's
/// queue (not published). Versioned like the Kafka topics: a breaking change ships on a new queue.
/// Failed commands end up in the matching "_error" queue (the dead-letter queue).
/// </summary>
public static class Queues
{
    /// <summary>Commands owned by the Shipment service (status changes asked for by the saga).</summary>
    public const string ShipmentCommands = "fleetflow.shipment.commands.v1";

    /// <summary>Commands owned by the Warehouse service (capacity reservations).</summary>
    public const string WarehouseCommands = "fleetflow.warehouse.commands.v1";

    /// <summary>Commands owned by the Fleet service (routes and driver assignments).</summary>
    public const string FleetCommands = "fleetflow.fleet.commands.v1";

    /// <summary>The orchestration saga's own queue: replies, timeouts and start messages.</summary>
    public const string ShipmentSaga = "fleetflow.orchestration.shipment-saga.v1";
}
