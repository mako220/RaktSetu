using Blood.Domain;

namespace Blood.Domain.Tests;

public class PolicyAndShelfLifeTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 28, 12, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData(BloodComponent.RedCells, 42)]
    [InlineData(BloodComponent.Platelets, 5)]
    [InlineData(BloodComponent.WholeBlood, 35)]
    [InlineData(BloodComponent.Plasma, 365)]
    public void CalculateExpiry_MatchesComponentShelfLife(BloodComponent component, int expectedDays)
    {
        var collected = Now;
        var expires = ComponentShelfLife.CalculateExpiry(component, collected);
        Assert.Equal(collected.AddDays(expectedDays), expires);
    }

    [Fact]
    public void IsExpiringSoon_FlagsWithinWarningWindowAndNotExpired()
    {
        Assert.True(ComponentShelfLife.IsExpiringSoon(Now.AddHours(24), Now, warningHours: 48));
        Assert.False(ComponentShelfLife.IsExpiringSoon(Now.AddHours(72), Now, warningHours: 48));
        Assert.False(ComponentShelfLife.IsExpiringSoon(Now.AddHours(-1), Now, warningHours: 48));
        Assert.True(ComponentShelfLife.IsExpired(Now.AddHours(-1), Now));
    }

    [Theory]
    [InlineData(0, 5)]
    [InlineData(1, 10)]
    [InlineData(2, 15)]
    [InlineData(15, 50)]
    public void GetSearchRadiusKm_EscalatesAndCapsAtMax(int step, double expectedKm)
    {
        Assert.Equal(expectedKm, UrgencyPolicy.GetSearchRadiusKm(step));
    }

    [Theory]
    [InlineData(UrgencyLevel.Critical, 5)]
    [InlineData(UrgencyLevel.High, 15)]
    [InlineData(UrgencyLevel.Routine, 60)]
    public void GetAcceptanceSla_ReturnsExpectedMinutes(UrgencyLevel urgency, int expectedMinutes)
    {
        Assert.Equal(TimeSpan.FromMinutes(expectedMinutes), UrgencyPolicy.GetAcceptanceSla(urgency));
    }
}
