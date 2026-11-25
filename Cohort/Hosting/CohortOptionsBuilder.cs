using System.Diagnostics.CodeAnalysis;
using Cohort.Application;
using Cohort.Domain;

namespace Cohort.Hosting;

/// <summary>Fluent builder for configuring <see cref="CohortOptions"/>.</summary>
public sealed class CohortOptionsBuilder
{
    private TenancyMode _tenancyMode = TenancyMode.Unconfigured;
    private string? _tenantPropertyName;
    private ISoftDeleteWriter? _softDeleteWriter;
    private string? _anonymisedAtPropertyName;
    private IAnonymiseUpdateHook? _anonymiseUpdateHook;
    private int _batchSize = 5000;
    private TimeSpan _lockTimeout = TimeSpan.FromSeconds(5);
    private string? _schedule;
    private string _timeZone = "UTC";

    /// <summary>Configures Cohort for a single-tenant host.</summary>
    public CohortOptionsBuilder SingleTenant()
    {
        _tenancyMode = TenancyMode.SingleTenant;
        _tenantPropertyName = null;
        return this;
    }

    /// <summary>
    /// Configures Cohort for a multi-tenant host using the specified <see cref="Guid"/> property
    /// name.
    /// </summary>
    public CohortOptionsBuilder MultiTenant(string tenantPropertyName)
    {
        ArgumentNullException.ThrowIfNull(tenantPropertyName);
        _tenancyMode = TenancyMode.MultiTenant;
        _tenantPropertyName = tenantPropertyName;
        return this;
    }

    /// <summary>
    /// Configures the soft-delete writer used for <see cref="RetentionStrategy.SoftDelete"/>.
    /// </summary>
    public CohortOptionsBuilder SoftDelete(ISoftDeleteWriter writer)
    {
        ArgumentNullException.ThrowIfNull(writer);
        _softDeleteWriter = writer;
        return this;
    }

    /// <summary>
    /// Configures flag-and-timestamp soft deletes with optional extra column assignments.
    /// </summary>
    public CohortOptionsBuilder SoftDeleteFlagAndTimestamp(
        string flagPropertyName,
        string deletedAtPropertyName,
        Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null
    ) =>
        SoftDelete(
            SoftDeleteWriters.FlagAndTimestamp(
                flagPropertyName,
                deletedAtPropertyName,
                extraAssignments
            )
        );

    /// <summary>
    /// Configures timestamp-only soft deletes with optional extra column assignments.
    /// </summary>
    public CohortOptionsBuilder SoftDeleteTimestampOnly(
        string deletedAtPropertyName,
        Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null
    ) => SoftDelete(SoftDeleteWriters.TimestampOnly(deletedAtPropertyName, extraAssignments));

    /// <summary>
    /// Configures the default anonymised-at property name and an optional update hook.
    /// </summary>
    [SuppressMessage(
        "Design",
        "RS0027:API with optional parameter(s) should have the most parameters amongst its public overloads",
        Justification = "Pinned v2 public API overload pair (Decision D5)."
    )]
    public CohortOptionsBuilder Anonymise(
        string anonymisedAtPropertyName,
        IAnonymiseUpdateHook? updateHook = null
    )
    {
        ArgumentNullException.ThrowIfNull(anonymisedAtPropertyName);
        _anonymisedAtPropertyName = anonymisedAtPropertyName;
        _anonymiseUpdateHook = updateHook;
        return this;
    }

    /// <summary>
    /// Configures the default anonymised-at property name and a delegate supplying extra
    /// assignments.
    /// </summary>
    public CohortOptionsBuilder Anonymise(
        string anonymisedAtPropertyName,
        Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>> extraAssignments
    )
    {
        ArgumentNullException.ThrowIfNull(extraAssignments);
        return Anonymise(
            anonymisedAtPropertyName,
            new DelegateAnonymiseUpdateHook(extraAssignments)
        );
    }

    /// <summary>Sets the maximum number of rows retired per batch transaction.</summary>
    public CohortOptionsBuilder BatchSize(int batchSize)
    {
        _batchSize = batchSize;
        return this;
    }

    /// <summary>Sets the PostgreSQL lock timeout applied to Cohort transactions.</summary>
    public CohortOptionsBuilder LockTimeout(TimeSpan lockTimeout)
    {
        _lockTimeout = lockTimeout;
        return this;
    }

    /// <summary>Sets the cron schedule expression for the background retention worker.</summary>
    public CohortOptionsBuilder Schedule(string schedule)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        _schedule = schedule;
        return this;
    }

    /// <summary>Sets the time zone identifier used for calendar boundary calculations.</summary>
    public CohortOptionsBuilder TimeZone(string timeZone)
    {
        ArgumentNullException.ThrowIfNull(timeZone);
        _timeZone = timeZone;
        return this;
    }

    internal CohortOptions Build() =>
        new(
            _tenancyMode,
            _tenantPropertyName,
            _softDeleteWriter,
            _anonymisedAtPropertyName,
            _anonymiseUpdateHook,
            _batchSize,
            _lockTimeout,
            _schedule,
            _timeZone
        );

    private sealed class DelegateAnonymiseUpdateHook : IAnonymiseUpdateHook
    {
        private readonly Func<
            ColumnAssignmentContext,
            IReadOnlyList<ColumnAssignment>
        > _extraAssignments;

        public DelegateAnonymiseUpdateHook(
            Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>> extraAssignments
        )
        {
            _extraAssignments = extraAssignments;
        }

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            return _extraAssignments(context);
        }
    }
}
