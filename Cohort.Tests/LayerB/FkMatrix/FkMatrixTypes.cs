namespace Cohort.Tests.LayerB.FkMatrix;

public enum FkNodeRole
{
    Unmarked,
    Exempt,
    RetainedPurge,
    RetainedAnonymise,
    RetainedSoftDelete,
}

public enum FkDeleteAction
{
    Cascade,
    Restrict,
    NoAction,
    SetNull,
    SetNullCols,
}

public enum FkTriggerAction
{
    CohortSweep,
    HostDelete,
}

public enum FkChildState
{
    NotApplicable,
    NotDue,
    Held,
    Due,
    LegalMin,
}

public enum FkRowPostState
{
    Survives,
    Purged,
    Anonymised,
    SoftDeleted,
    FkNulled,
    FkSubsetNulled,
    AnonymisedAndFkNulled,
    AnonymisedAndFkSubsetNulled,
    SoftDeletedAndFkNulled,
    SoftDeletedAndFkSubsetNulled,
}

public sealed record FkMatrixCell(
    string CaseId,
    FkNodeRole ChildRole,
    FkDeleteAction FkAction,
    FkNodeRole ParentRole,
    FkChildState ChildState,
    FkTriggerAction Trigger
);

public sealed record FkMatrixExclusion(
    string Key,
    FkNodeRole ChildRole,
    FkDeleteAction FkAction,
    FkNodeRole ParentRole,
    FkTriggerAction Trigger,
    string Reason
);

public sealed record FkExpectedOutcome(
    FkRowPostState ParentPostState,
    FkRowPostState ChildPostState,
    bool ExpectCh001,
    bool ExpectParentBlocked,
    bool ExpectHostDeleteProtected
);

public sealed record FkMatrixEnumeration(
    IReadOnlyList<FkMatrixCell> Cells,
    IReadOnlyList<FkMatrixExclusion> Exclusions
);
