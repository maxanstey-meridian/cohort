using Cohort.Application;

namespace Cohort.Hosting;

/// <summary>Immutable runtime configuration built by <see cref="CohortOptionsBuilder"/>.</summary>
public sealed class CohortOptions
{
    internal CohortOptions(
        TenancyMode tenancyMode,
        string? tenantPropertyName,
        ISoftDeleteWriter? softDeleteWriter,
        string? anonymisedAtPropertyName,
        IAnonymiseUpdateHook? anonymiseUpdateHook,
        int batchSize,
        TimeSpan lockTimeout,
        string? schedule,
        string timeZone
    )
    {
        TenancyMode = tenancyMode;
        TenantPropertyName = tenantPropertyName;
        SoftDeleteWriter = softDeleteWriter;
        AnonymisedAtPropertyName = anonymisedAtPropertyName;
        AnonymiseUpdateHook = anonymiseUpdateHook;
        BatchSize = batchSize;
        LockTimeout = lockTimeout;
        Schedule = schedule;
        TimeZone = timeZone;
    }

    /// <summary>Gets the configured tenancy mode.</summary>
    public TenancyMode TenancyMode { get; }

    /// <summary>
    /// Gets the CLR tenant property name when <see cref="TenancyMode"/> is
    /// <see cref="TenancyMode.MultiTenant"/>.
    /// </summary>
    public string? TenantPropertyName { get; }

    /// <summary>Gets the optional soft-delete column writer.</summary>
    public ISoftDeleteWriter? SoftDeleteWriter { get; }

    /// <summary>Gets the optional default anonymised-at CLR property name.</summary>
    public string? AnonymisedAtPropertyName { get; }

    /// <summary>Gets the optional extra-assignment hook for anonymisation updates.</summary>
    public IAnonymiseUpdateHook? AnonymiseUpdateHook { get; }

    /// <summary>Gets the maximum number of rows retired per batch transaction.</summary>
    public int BatchSize { get; }

    /// <summary>Gets the PostgreSQL lock timeout applied to Cohort transactions.</summary>
    public TimeSpan LockTimeout { get; }

    /// <summary>Gets the optional cron expression used by the scheduled worker.</summary>
    public string? Schedule { get; }

    /// <summary>
    /// Gets the IANA or Windows time zone identifier used for calendar boundary calculations.
    /// </summary>
    public string TimeZone { get; }
}
