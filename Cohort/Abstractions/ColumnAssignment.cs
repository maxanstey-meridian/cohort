using System.Diagnostics.CodeAnalysis;

namespace Cohort.Domain;

/// <summary>
/// Represents a column mutation applied during a soft-delete or anonymise update.
/// </summary>
public abstract record ColumnAssignment
{
    private ColumnAssignment(string propertyName)
    {
        ArgumentNullException.ThrowIfNull(propertyName);
        PropertyName = propertyName;
    }

    /// <summary>Gets the CLR property name whose mapped column will be updated.</summary>
    public string PropertyName { get; }

    /// <summary>Sets the mapped column to a fixed parameter value.</summary>
    [SuppressMessage(
        "Naming",
        "CA1716:Identifiers should not match keywords",
        Justification = "Pinned v2 public API name (Decision D5)."
    )]
    public sealed record Set : ColumnAssignment
    {
        /// <summary>Initializes a new <see cref="Set"/> column assignment.</summary>
        /// <param name="propertyName">The CLR property name to update.</param>
        /// <param name="value">The value to assign.</param>
        public Set(string propertyName, object? value)
            : base(propertyName)
        {
            Value = value;
        }

        /// <summary>Gets the value to assign to the column.</summary>
        public object? Value { get; }
    }

    /// <summary>Increments a numeric mapped column by a fixed delta.</summary>
    public sealed record Increment : ColumnAssignment
    {
        /// <summary>Initializes a new <see cref="Increment"/> column assignment.</summary>
        /// <param name="propertyName">The CLR property name to increment.</param>
        /// <param name="delta">The amount to add to the existing column value.</param>
        public Increment(string propertyName, int delta = 1)
            : base(propertyName)
        {
            Delta = delta;
        }

        /// <summary>Gets the increment delta.</summary>
        public int Delta { get; }
    }
}
