namespace Blood.Domain;

public sealed record GeoPoint(double Latitude, double Longitude);

public sealed record Hospital(
    Guid Id,
    string Name,
    GeoPoint Location);

public sealed record BloodBank(
    Guid Id,
    string Name,
    GeoPoint Location);

public sealed record Donor(
    Guid Id,
    string Name,
    BloodGroup BloodGroup,
    DateTimeOffset? LastDonationAt,
    GeoPoint Location,
    bool Available,
    string Phone);

public sealed record BloodUnit(
    Guid Id,
    Guid BankId,
    BloodGroup BloodGroup,
    BloodComponent Component,
    DateTimeOffset CollectedAt,
    DateTimeOffset ExpiresAt,
    UnitStatus Status);

public sealed record BloodRequest(
    Guid Id,
    Guid HospitalId,
    BloodGroup BloodGroup,
    int UnitsNeeded,
    int UnitsRemaining,
    UrgencyLevel Urgency,
    RequestStatus Status,
    DateTimeOffset CreatedAt);

public sealed record RequestMatch(
    Guid Id,
    Guid RequestId,
    Guid? DonorId,
    Guid? UnitId,
    MatchSource Source,
    MatchStatus Status,
    DateTimeOffset CreatedAt);

public sealed record OutboxMessage(
    Guid Id,
    string Topic,
    string Key,
    string Payload,
    DateTimeOffset CreatedAt,
    DateTimeOffset? PublishedAt);

public sealed record AuditEntry(
    Guid Id,
    string Entity,
    Guid EntityId,
    string Action,
    string Actor,
    DateTimeOffset At,
    string? Details);
