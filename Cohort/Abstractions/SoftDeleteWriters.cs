using Cohort.Domain;

namespace Cohort.Application;

/// <summary>
/// Factory methods for creating built-in and custom <see cref="ISoftDeleteWriter"/> instances.
/// </summary>
public static class SoftDeleteWriters
{
    /// <summary>
    /// Creates a writer that sets a boolean soft-delete flag to <see langword="true"/> and stamps a
    /// deleted-at timestamp.
    /// </summary>
    public static ISoftDeleteWriter FlagAndTimestamp(
        string flagPropertyName,
        string deletedAtPropertyName,
        Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null
    )
    {
        ArgumentNullException.ThrowIfNull(flagPropertyName);
        ArgumentNullException.ThrowIfNull(deletedAtPropertyName);
        return new FlagAndTimestampWriter(
            flagPropertyName,
            deletedAtPropertyName,
            extraAssignments
        );
    }

    /// <summary>Creates a writer that stamps only a nullable deleted-at timestamp.</summary>
    public static ISoftDeleteWriter TimestampOnly(
        string deletedAtPropertyName,
        Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null
    )
    {
        ArgumentNullException.ThrowIfNull(deletedAtPropertyName);
        return new TimestampOnlyWriter(deletedAtPropertyName, extraAssignments);
    }

    /// <summary>
    /// Creates a writer from a marker property name and a custom assignment delegate.
    /// </summary>
    public static ISoftDeleteWriter Custom(
        string markerPropertyName,
        Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>> assignments
    )
    {
        ArgumentNullException.ThrowIfNull(markerPropertyName);
        ArgumentNullException.ThrowIfNull(assignments);
        return new CustomWriter(markerPropertyName, assignments);
    }

    private sealed class FlagAndTimestampWriter : ISoftDeleteWriter
    {
        private readonly string _flagPropertyName;
        private readonly string _deletedAtPropertyName;
        private readonly Func<
            ColumnAssignmentContext,
            IReadOnlyList<ColumnAssignment>
        >? _extraAssignments;

        public FlagAndTimestampWriter(
            string flagPropertyName,
            string deletedAtPropertyName,
            Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments
        )
        {
            _flagPropertyName = flagPropertyName;
            _deletedAtPropertyName = deletedAtPropertyName;
            _extraAssignments = extraAssignments;
        }

        public string MarkerPropertyName => _flagPropertyName;

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            var list = new List<ColumnAssignment>
            {
                new ColumnAssignment.Set(_flagPropertyName, true),
                new ColumnAssignment.Set(_deletedAtPropertyName, context.Now),
            };

            var extra = _extraAssignments?.Invoke(context);
            if (extra is not null)
            {
                list.AddRange(extra);
            }

            return list;
        }
    }

    private sealed class TimestampOnlyWriter : ISoftDeleteWriter
    {
        private readonly string _deletedAtPropertyName;
        private readonly Func<
            ColumnAssignmentContext,
            IReadOnlyList<ColumnAssignment>
        >? _extraAssignments;

        public TimestampOnlyWriter(
            string deletedAtPropertyName,
            Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments
        )
        {
            _deletedAtPropertyName = deletedAtPropertyName;
            _extraAssignments = extraAssignments;
        }

        public string MarkerPropertyName => _deletedAtPropertyName;

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            var list = new List<ColumnAssignment>
            {
                new ColumnAssignment.Set(_deletedAtPropertyName, context.Now),
            };

            var extra = _extraAssignments?.Invoke(context);
            if (extra is not null)
            {
                list.AddRange(extra);
            }

            return list;
        }
    }

    private sealed class CustomWriter : ISoftDeleteWriter
    {
        private readonly string _markerPropertyName;
        private readonly Func<
            ColumnAssignmentContext,
            IReadOnlyList<ColumnAssignment>
        > _assignments;

        public CustomWriter(
            string markerPropertyName,
            Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>> assignments
        )
        {
            _markerPropertyName = markerPropertyName;
            _assignments = assignments;
        }

        public string MarkerPropertyName => _markerPropertyName;

        public IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            return _assignments(context);
        }
    }
}
