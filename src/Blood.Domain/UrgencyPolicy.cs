namespace Blood.Domain;

/// <summary>
/// Urgency SLAs and search-radius escalation rules.
/// </summary>
public static class UrgencyPolicy
{
    public const double DefaultInitialRadiusKm = 5.0;
    public const double DefaultEscalationStepKm = 5.0;
    public const double DefaultMaxRadiusKm = 50.0;

    public static TimeSpan GetAcceptanceSla(UrgencyLevel urgency) => urgency switch
    {
        UrgencyLevel.Critical => TimeSpan.FromMinutes(5),
        UrgencyLevel.High => TimeSpan.FromMinutes(15),
        UrgencyLevel.Routine => TimeSpan.FromMinutes(60),
        _ => throw new ArgumentOutOfRangeException(nameof(urgency), urgency, "Unknown urgency level.")
    };

    public static double GetSearchRadiusKm(
        int escalationStep,
        double initialRadiusKm = DefaultInitialRadiusKm,
        double escalationStepKm = DefaultEscalationStepKm,
        double maxRadiusKm = DefaultMaxRadiusKm)
    {
        if (escalationStep < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(escalationStep), "Escalation step cannot be negative.");
        }

        if (initialRadiusKm <= 0 || escalationStepKm < 0 || maxRadiusKm < initialRadiusKm)
        {
            throw new ArgumentException("Invalid radius configuration.");
        }

        var radius = initialRadiusKm + (escalationStep * escalationStepKm);
        return Math.Min(radius, maxRadiusKm);
    }
}
