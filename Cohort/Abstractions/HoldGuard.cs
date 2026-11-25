namespace Cohort.Domain;

/// <summary>Defines constants used by the PostgreSQL hold-guard trigger.</summary>
public static class HoldGuard
{
    /// <summary>The PostgreSQL SQLSTATE raised when a trigger blocks held-row deletion.</summary>
    public const string SqlState = "CH001";
}
