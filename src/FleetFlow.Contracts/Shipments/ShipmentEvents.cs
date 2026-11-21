namespace FleetFlow.Contracts.Shipments;

/// <summary>Public event contract. Kept separate from the domain event so the domain can change freely.</summary>
public sealed record AddressV1(string Line1, string City, string PostalCode, string CountryCode, double Latitude, double Longitude);

public sealed record ShipmentCreatedV1(
    Guid ShipmentId, string TrackingNumber, AddressV1 Origin, AddressV1 Destination,
    decimal WeightKg, long Sequence, DateTimeOffset OccurredAt);

public sealed record ShipmentStatusChangedV1(
    Guid ShipmentId, string FromStatus, string ToStatus, string? Reason,
    long Sequence, DateTimeOffset OccurredAt);
