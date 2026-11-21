namespace FleetFlow.Contracts;

/// <summary>Kafka topic names. Versioned so a breaking schema change ships as a new topic.</summary>
public static class Topics
{
    /// <summary>Shipment lifecycle facts, keyed by ShipmentId.</summary>
    public const string ShipmentLifecycle = "fleetflow.shipment.lifecycle.v1";

    /// <summary>Raw GPS/tracking pings, keyed by ShipmentId.</summary>
    public const string TrackingEvents = "fleetflow.tracking.events.v1";
}

/// <summary>Kafka header names carried by every FleetFlow event.</summary>
public static class EventHeaders
{
    public const string MessageId = "message-id";
    public const string MessageType = "message-type";
    public const string CorrelationId = "correlation-id";
    public const string OccurredAt = "occurred-at";
    public const string Sequence = "sequence";
}
