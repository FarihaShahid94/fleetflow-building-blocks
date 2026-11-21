namespace FleetFlow.SharedKernel;

/// <summary>A fact raised by an aggregate. Converted to an outbox message in the same transaction.</summary>
public interface IDomainEvent
{
    Guid EventId { get; }
    DateTimeOffset OccurredAt { get; }
}

public interface IHasDomainEvents
{
    IReadOnlyCollection<IDomainEvent> DomainEvents { get; }
    void ClearDomainEvents();
}
