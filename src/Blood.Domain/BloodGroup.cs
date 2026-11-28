namespace Blood.Domain;

/// <summary>
/// ABO/Rh blood group classifications.
/// </summary>
public enum BloodGroup
{
    ONegative,
    OPositive,
    ANegative,
    APositive,
    BNegative,
    BPositive,
    ABNegative,
    ABPositive
}

/// <summary>
/// Helpers for converting <see cref="BloodGroup"/> values to and from standard string codes (e.g. "O-", "AB+").
/// </summary>
public static class BloodGroupExtensions
{
    private static readonly IReadOnlyDictionary<BloodGroup, string> ToCodeMap =
        new Dictionary<BloodGroup, string>
        {
            [BloodGroup.ONegative] = "O-",
            [BloodGroup.OPositive] = "O+",
            [BloodGroup.ANegative] = "A-",
            [BloodGroup.APositive] = "A+",
            [BloodGroup.BNegative] = "B-",
            [BloodGroup.BPositive] = "B+",
            [BloodGroup.ABNegative] = "AB-",
            [BloodGroup.ABPositive] = "AB+"
        };

    private static readonly IReadOnlyDictionary<string, BloodGroup> FromCodeMap =
        ToCodeMap.ToDictionary(kv => kv.Value, kv => kv.Key, StringComparer.OrdinalIgnoreCase);

    public static string ToCode(this BloodGroup group) =>
        ToCodeMap.TryGetValue(group, out var code)
            ? code
            : throw new ArgumentOutOfRangeException(nameof(group), group, "Unknown blood group.");

    public static bool TryParseCode(string? code, out BloodGroup group)
    {
        if (string.IsNullOrWhiteSpace(code))
        {
            group = default;
            return false;
        }

        return FromCodeMap.TryGetValue(code.Trim(), out group);
    }

    public static BloodGroup ParseCode(string code)
    {
        if (TryParseCode(code, out var group))
        {
            return group;
        }

        throw new ArgumentException($"Invalid blood group code: '{code}'.", nameof(code));
    }
}
