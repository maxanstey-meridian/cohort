using System.Collections.ObjectModel;

namespace Cohort.Tests.Support.Judge;

public abstract record RowExpectation
{
    private protected RowExpectation(IReadOnlyDictionary<string, object?> keyValues)
    {
        ArgumentNullException.ThrowIfNull(keyValues);
        if (keyValues.Count == 0)
        {
            throw new ArgumentException(
                "At least one key column must be specified.",
                nameof(keyValues)
            );
        }

        KeyValues = keyValues;
    }

    public IReadOnlyDictionary<string, object?> KeyValues { get; }

    public static RowExpectation Present(
        IReadOnlyDictionary<string, object?> keyValues,
        IReadOnlyDictionary<string, object?> expectedColumnValues
    ) => new PresentRowExpectation(keyValues, expectedColumnValues);

    public static RowExpectation Purged(IReadOnlyDictionary<string, object?> keyValues) =>
        new PurgedRowExpectation(keyValues);

    public static RowExpectation SoftDeleted(
        IReadOnlyDictionary<string, object?> keyValues,
        string? flagColumn,
        string deletedAtColumn,
        DateTimeOffset? expectedDeletedAtMin = null,
        IReadOnlyDictionary<string, object?>? expectedColumnValues = null
    ) =>
        new SoftDeletedRowExpectation(
            keyValues,
            flagColumn,
            deletedAtColumn,
            expectedDeletedAtMin,
            expectedColumnValues
        );

    public static RowExpectation Anonymised(
        IReadOnlyDictionary<string, object?> keyValues,
        IReadOnlyDictionary<string, object?> expectedBlankColumns,
        string anonymisedAtColumn
    ) => new AnonymisedRowExpectation(keyValues, expectedBlankColumns, anonymisedAtColumn);
}

public sealed record PresentRowExpectation : RowExpectation
{
    public PresentRowExpectation(
        IReadOnlyDictionary<string, object?> keyValues,
        IReadOnlyDictionary<string, object?> expectedColumnValues
    )
        : base(keyValues)
    {
        ArgumentNullException.ThrowIfNull(expectedColumnValues);
        ExpectedColumnValues = expectedColumnValues;
    }

    public IReadOnlyDictionary<string, object?> ExpectedColumnValues { get; }
}

public sealed record PurgedRowExpectation : RowExpectation
{
    public PurgedRowExpectation(IReadOnlyDictionary<string, object?> keyValues)
        : base(keyValues) { }
}

public sealed record SoftDeletedRowExpectation : RowExpectation
{
    public SoftDeletedRowExpectation(
        IReadOnlyDictionary<string, object?> keyValues,
        string? flagColumn,
        string deletedAtColumn,
        DateTimeOffset? expectedDeletedAtMin = null,
        IReadOnlyDictionary<string, object?>? expectedColumnValues = null
    )
        : base(keyValues)
    {
        if (flagColumn is not null && string.IsNullOrWhiteSpace(flagColumn))
        {
            throw new ArgumentException(
                "Flag column cannot be empty or whitespace when provided.",
                nameof(flagColumn)
            );
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(deletedAtColumn);

        FlagColumn = flagColumn;
        DeletedAtColumn = deletedAtColumn;
        ExpectedDeletedAtMin = expectedDeletedAtMin;
        ExpectedColumnValues = expectedColumnValues ?? ReadOnlyDictionary<string, object?>.Empty;
    }

    public string? FlagColumn { get; }

    public string DeletedAtColumn { get; }

    public DateTimeOffset? ExpectedDeletedAtMin { get; }

    public IReadOnlyDictionary<string, object?> ExpectedColumnValues { get; }
}

public sealed record AnonymisedRowExpectation : RowExpectation
{
    public AnonymisedRowExpectation(
        IReadOnlyDictionary<string, object?> keyValues,
        IReadOnlyDictionary<string, object?> expectedBlankColumns,
        string anonymisedAtColumn
    )
        : base(keyValues)
    {
        ArgumentNullException.ThrowIfNull(expectedBlankColumns);
        ArgumentException.ThrowIfNullOrWhiteSpace(anonymisedAtColumn);

        ExpectedBlankColumns = expectedBlankColumns;
        AnonymisedAtColumn = anonymisedAtColumn;
    }

    public IReadOnlyDictionary<string, object?> ExpectedBlankColumns { get; }

    public string AnonymisedAtColumn { get; }
}
