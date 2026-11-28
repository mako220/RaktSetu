using Blood.Domain;

namespace Blood.Domain.Tests;

public class DonorEligibilityTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 28, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public void IsEligible_ReturnsFalse_WhenDonorUnavailable()
    {
        Assert.False(DonorEligibility.IsEligible(available: false, lastDonationAt: null, Now));
    }

    [Fact]
    public void IsEligible_ReturnsTrue_WhenAvailableAndNeverDonated()
    {
        Assert.True(DonorEligibility.IsEligible(available: true, lastDonationAt: null, Now));
    }

    [Fact]
    public void IsEligible_ReturnsFalse_WhenWithinCooldownPeriod()
    {
        var lastDonation = Now.AddDays(-89);
        Assert.False(DonorEligibility.IsEligible(available: true, lastDonation, Now));
        Assert.Equal(1, DonorEligibility.DaysUntilEligible(lastDonation, Now));
    }

    [Fact]
    public void IsEligible_ReturnsTrue_AtExactCooldownBoundary()
    {
        var lastDonation = Now.AddDays(-90);
        Assert.True(DonorEligibility.IsEligible(available: true, lastDonation, Now));
        Assert.Equal(0, DonorEligibility.DaysUntilEligible(lastDonation, Now));
    }
}
