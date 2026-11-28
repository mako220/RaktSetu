using Blood.Domain;

namespace Blood.Domain.Tests;

public class BloodCompatibilityTests
{
    [Theory]
    [InlineData("O-", new[] { "O-" })]
    [InlineData("O+", new[] { "O+", "O-" })]
    [InlineData("A-", new[] { "A-", "O-" })]
    [InlineData("A+", new[] { "A+", "A-", "O+", "O-" })]
    [InlineData("B-", new[] { "B-", "O-" })]
    [InlineData("B+", new[] { "B+", "B-", "O+", "O-" })]
    [InlineData("AB-", new[] { "AB-", "A-", "B-", "O-" })]
    [InlineData("AB+", new[] { "AB+", "AB-", "A+", "A-", "B+", "B-", "O+", "O-" })]
    public void GetCompatibleDonorGroups_ReturnsExpectedGroupsWithExactMatchFirst(
        string recipientCode,
        string[] expectedDonorCodes)
    {
        var recipient = BloodGroupExtensions.ParseCode(recipientCode);

        var compatible = BloodCompatibility.GetCompatibleDonorGroups(recipient)
            .Select(g => g.ToCode())
            .ToArray();

        Assert.Equal(expectedDonorCodes, compatible);
        Assert.Equal(recipientCode, compatible[0]);
        Assert.Equal("O-", compatible[^1]);
    }

    [Theory]
    [InlineData("O-", "AB+", true)]
    [InlineData("O-", "O-", true)]
    [InlineData("O+", "O-", false)]
    [InlineData("A+", "A-", false)]
    [InlineData("B+", "A+", false)]
    [InlineData("AB+", "O+", false)]
    [InlineData("A-", "AB-", true)]
    public void IsCompatible_EvaluatesDonorRecipientPairsCorrectly(
        string donorCode,
        string recipientCode,
        bool expected)
    {
        var donor = BloodGroupExtensions.ParseCode(donorCode);
        var recipient = BloodGroupExtensions.ParseCode(recipientCode);

        Assert.Equal(expected, BloodCompatibility.IsCompatible(donor, recipient));
    }

    [Theory]
    [InlineData("o-", BloodGroup.ONegative)]
    [InlineData(" ab+ ", BloodGroup.ABPositive)]
    [InlineData("B+", BloodGroup.BPositive)]
    public void ParseCode_IsCaseInsensitiveAndTrimsWhitespace(string input, BloodGroup expected)
    {
        Assert.Equal(expected, BloodGroupExtensions.ParseCode(input));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("X+")]
    public void TryParseCode_ReturnsFalseForInvalidInput(string? input)
    {
        Assert.False(BloodGroupExtensions.TryParseCode(input, out _));
    }
}
