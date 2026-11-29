using System.Text.Json;

namespace Blood.Infrastructure.Events;

public static class KafkaTopics
{
    public const string RequestsCreated = "requests.created";
    public const string RequestsMatched = "requests.matched";
    public const string RequestsFulfilled = "requests.fulfilled";
    public const string DonationsCompleted = "donations.completed";
    public const string StockChanged = "stock.changed";
    public const string AlertsShortage = "alerts.shortage";
    public const string AlertsExpiry = "alerts.expiry";
    public const string NotificationsDonor = "notifications.donor";
    public const string NotificationsDonorRetry = "notifications.donor.retry";
    public const string NotificationsDonorDlq = "notifications.donor.dlq";

    public static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
}

public sealed record RequestCreatedEvent(
    Guid EventId,
    Guid RequestId,
    Guid HospitalId,
    string BloodGroup,
    int UnitsNeeded,
    string Urgency,
    DateTimeOffset CreatedAt);

public sealed record RequestMatchedEvent(
    Guid EventId,
    Guid RequestId,
    Guid MatchId,
    string Source,
    Guid? BankId,
    Guid? UnitId,
    Guid? DonorId,
    int UnitsRemaining,
    DateTimeOffset OccurredAt);

public sealed record RequestFulfilledEvent(
    Guid EventId,
    Guid RequestId,
    Guid HospitalId,
    string BloodGroup,
    DateTimeOffset FulfilledAt);

public sealed record DonationCompletedEvent(
    Guid EventId,
    Guid BankId,
    Guid UnitId,
    Guid? DonorId,
    string BloodGroup,
    string Component,
    DateTimeOffset CollectedAt,
    DateTimeOffset ExpiresAt);

public sealed record StockChangedEvent(
    Guid EventId,
    Guid BankId,
    string BloodGroup,
    int Delta,
    string Reason,
    DateTimeOffset OccurredAt);

public sealed record NotificationDonorEvent(
    Guid EventId,
    Guid RequestId,
    Guid DonorId,
    Guid HospitalId,
    string BloodGroup,
    string Urgency,
    double DistanceKm,
    int Attempt,
    DateTimeOffset CreatedAt);

public sealed record AlertShortageEvent(
    Guid EventId,
    Guid BankId,
    string BloodGroup,
    long CurrentStock,
    int Threshold,
    DateTimeOffset OccurredAt);

public sealed record AlertExpiryEvent(
    Guid EventId,
    Guid BankId,
    Guid UnitId,
    string BloodGroup,
    string Component,
    DateTimeOffset ExpiresAt,
    double HoursRemaining,
    DateTimeOffset OccurredAt);
