using Blood.Infrastructure.Events;

namespace Blood.Notifier;

/// <summary>
/// Simulates SMS/webhook delivery. Replace with a real provider (Twilio, etc.) in production.
/// </summary>
public sealed class DonorNotificationChannel
{
    private readonly ILogger<DonorNotificationChannel> _logger;

    public DonorNotificationChannel(ILogger<DonorNotificationChannel> logger)
    {
        _logger = logger;
    }

    public Task SendAsync(NotificationDonorEvent evt, CancellationToken ct)
    {
        // Simulate: in a real system call Twilio or push a webhook here.
        _logger.LogInformation(
            "[SMS/MOCK] → Donor {DonorId}: urgent {BloodGroup} blood needed at hospital {HospitalId} " +
            "({Distance:F1} km away). Request {RequestId}.",
            evt.DonorId, evt.BloodGroup, evt.HospitalId, evt.DistanceKm, evt.RequestId);

        return Task.CompletedTask;
    }
}
