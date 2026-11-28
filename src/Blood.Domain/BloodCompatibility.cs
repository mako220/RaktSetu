namespace Blood.Domain;

/// <summary>
/// Red blood cell compatibility rules.
/// Compatible donor groups are ordered by preference: exact match first,
/// preserving universal donor O- for last when alternatives exist.
/// </summary>
public static class BloodCompatibility
{
    private static readonly IReadOnlyDictionary<BloodGroup, BloodGroup[]> CompatibleDonorsByRecipient =
        new Dictionary<BloodGroup, BloodGroup[]>
        {
            [BloodGroup.ONegative] = [BloodGroup.ONegative],
            [BloodGroup.OPositive] = [BloodGroup.OPositive, BloodGroup.ONegative],
            [BloodGroup.ANegative] = [BloodGroup.ANegative, BloodGroup.ONegative],
            [BloodGroup.APositive] = [BloodGroup.APositive, BloodGroup.ANegative, BloodGroup.OPositive, BloodGroup.ONegative],
            [BloodGroup.BNegative] = [BloodGroup.BNegative, BloodGroup.ONegative],
            [BloodGroup.BPositive] = [BloodGroup.BPositive, BloodGroup.BNegative, BloodGroup.OPositive, BloodGroup.ONegative],
            [BloodGroup.ABNegative] = [BloodGroup.ABNegative, BloodGroup.ANegative, BloodGroup.BNegative, BloodGroup.ONegative],
            [BloodGroup.ABPositive] =
            [
                BloodGroup.ABPositive, BloodGroup.ABNegative,
                BloodGroup.APositive, BloodGroup.ANegative,
                BloodGroup.BPositive, BloodGroup.BNegative,
                BloodGroup.OPositive, BloodGroup.ONegative
            ]
        };

    /// <summary>
    /// Returns all compatible donor blood groups for <paramref name="recipient"/>, ordered from most preferred to least preferred.
    /// </summary>
    public static IReadOnlyList<BloodGroup> GetCompatibleDonorGroups(BloodGroup recipient) =>
        CompatibleDonorsByRecipient.TryGetValue(recipient, out var groups)
            ? groups
            : throw new ArgumentOutOfRangeException(nameof(recipient), recipient, "Unknown blood group.");

    /// <summary>
    /// Returns true if a unit or donor of <paramref name="donor"/> can safely be transfused to <paramref name="recipient"/>.
    /// </summary>
    public static bool IsCompatible(BloodGroup donor, BloodGroup recipient) =>
        GetCompatibleDonorGroups(recipient).Contains(donor);
}
