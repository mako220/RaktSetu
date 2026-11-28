namespace Blood.Domain;

/// <summary>
/// Rules governing whether a donor is eligible to donate at a given point in time.
/// </summary>
public static class DonorEligibility
{
    public const int DefaultMinDaysBetweenDonations = 90;

    public static bool IsEligible(
        bool available,
        DateTimeOffset? lastDonationAt,
        DateTimeOffset now,
        int minDaysBetweenDonations = DefaultMinDaysBetweenDonations)
    {
        if (minDaysBetweenDonations < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(minDaysBetweenDonations), "Minimum days cannot be negative.");
        }

        if (!available)
        {
            return false;
        }

        if (lastDonationAt is null)
        {
            return true;
        }

        return now - lastDonationAt.Value >= TimeSpan.FromDays(minDaysBetweenDonations);
    }

    public static int DaysUntilEligible(
        DateTimeOffset? lastDonationAt,
        DateTimeOffset now,
        int minDaysBetweenDonations = DefaultMinDaysBetweenDonations)
    {
        if (minDaysBetweenDonations < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(minDaysBetweenDonations), "Minimum days cannot be negative.");
        }

        if (lastDonationAt is null)
        {
            return 0;
        }

        var eligibleAt = lastDonationAt.Value.AddDays(minDaysBetweenDonations);
        if (now >= eligibleAt)
        {
            return 0;
        }

        return (int)Math.Ceiling((eligibleAt - now).TotalDays);
    }
}
