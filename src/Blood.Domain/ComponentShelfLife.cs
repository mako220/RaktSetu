namespace Blood.Domain;

/// <summary>
/// Shelf-life and expiry evaluation rules per blood component.
/// </summary>
public static class ComponentShelfLife
{
    public const int DefaultWarningHours = 48;

    public static TimeSpan GetShelfLife(BloodComponent component) => component switch
    {
        BloodComponent.RedCells => TimeSpan.FromDays(42),
        BloodComponent.Platelets => TimeSpan.FromDays(5),
        BloodComponent.WholeBlood => TimeSpan.FromDays(35),
        BloodComponent.Plasma => TimeSpan.FromDays(365),
        _ => throw new ArgumentOutOfRangeException(nameof(component), component, "Unknown blood component.")
    };

    public static DateTimeOffset CalculateExpiry(BloodComponent component, DateTimeOffset collectedAt) =>
        collectedAt.Add(GetShelfLife(component));

    public static bool IsExpired(DateTimeOffset expiresAt, DateTimeOffset now) =>
        now >= expiresAt;

    public static bool IsExpiringSoon(
        DateTimeOffset expiresAt,
        DateTimeOffset now,
        int warningHours = DefaultWarningHours)
    {
        if (warningHours <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(warningHours), "Warning hours must be positive.");
        }

        return !IsExpired(expiresAt, now) && expiresAt - now <= TimeSpan.FromHours(warningHours);
    }
}
