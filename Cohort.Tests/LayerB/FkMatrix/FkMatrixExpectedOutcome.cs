namespace Cohort.Tests.LayerB.FkMatrix;

public static class FkMatrixExpectedOutcome
{
    public static bool IsRetained(FkNodeRole role) =>
        role
            is FkNodeRole.RetainedPurge
                or FkNodeRole.RetainedAnonymise
                or FkNodeRole.RetainedSoftDelete;

    public static FkMatrixEnumeration EnumerateCells()
    {
        var cells = new List<FkMatrixCell>();
        var exclusions = new List<FkMatrixExclusion>();

        foreach (var trigger in Enum.GetValues<FkTriggerAction>())
        {
            foreach (var parentRole in Enum.GetValues<FkNodeRole>())
            {
                foreach (var fkAction in Enum.GetValues<FkDeleteAction>())
                {
                    foreach (var childRole in Enum.GetValues<FkNodeRole>())
                    {
                        if (trigger == FkTriggerAction.CohortSweep && !IsRetained(parentRole))
                        {
                            exclusions.Add(
                                new FkMatrixExclusion(
                                    BuildExclusionKey(childRole, fkAction, parentRole, trigger),
                                    childRole,
                                    fkAction,
                                    parentRole,
                                    trigger,
                                    $"CohortSweep cannot target an {parentRole} parent table."
                                )
                            );
                            continue;
                        }

                        foreach (var childState in GetChildStates(childRole, parentRole, trigger))
                        {
                            cells.Add(
                                new FkMatrixCell(
                                    BuildCaseId(
                                        childRole,
                                        fkAction,
                                        parentRole,
                                        childState,
                                        trigger
                                    ),
                                    childRole,
                                    fkAction,
                                    parentRole,
                                    childState,
                                    trigger
                                )
                            );
                        }
                    }
                }
            }
        }

        return new FkMatrixEnumeration(cells, exclusions);
    }

    public static FkExpectedOutcome Compute(
        FkNodeRole childRole,
        FkDeleteAction fkAction,
        FkNodeRole parentRole,
        FkChildState childState,
        FkTriggerAction trigger
    )
    {
        if (trigger == FkTriggerAction.CohortSweep && !IsRetained(parentRole))
        {
            throw new ArgumentException(
                $"CohortSweep is structurally impossible when ParentRole is {parentRole}.",
                nameof(parentRole)
            );
        }

        if (!IsRetained(childRole) && childState != FkChildState.NotApplicable)
        {
            throw new ArgumentException(
                $"ChildRole {childRole} must use FkChildState.NotApplicable, not {childState}.",
                nameof(childState)
            );
        }

        if (IsRetained(childRole) && childState == FkChildState.NotApplicable)
        {
            throw new ArgumentException(
                $"Retained ChildRole {childRole} cannot use FkChildState.NotApplicable.",
                nameof(childState)
            );
        }

        return trigger switch
        {
            FkTriggerAction.CohortSweep => ComputeCohortSweep(
                childRole,
                fkAction,
                parentRole,
                childState
            ),
            FkTriggerAction.HostDelete => ComputeHostDelete(childRole, fkAction, childState),
            _ => throw new ArgumentOutOfRangeException(nameof(trigger), trigger, null),
        };
    }

    private static FkExpectedOutcome ComputeCohortSweep(
        FkNodeRole childRole,
        FkDeleteAction fkAction,
        FkNodeRole parentRole,
        FkChildState childState
    )
    {
        if (parentRole is FkNodeRole.RetainedAnonymise or FkNodeRole.RetainedSoftDelete)
        {
            // Anonymise and SoftDelete update the parent row in place without DELETE,
            // so PostgreSQL ON DELETE actions never fire.
            var parentPostState = StrategyPostState(parentRole);
            var childPostState =
                childState == FkChildState.Due
                    ? StrategyPostState(childRole)
                    : FkRowPostState.Survives;

            return new FkExpectedOutcome(
                parentPostState,
                childPostState,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: false
            );
        }

        // ParentRole == RetainedPurge: parent is due for physical DELETE.
        return fkAction switch
        {
            FkDeleteAction.SetNull => ComputeSweepPurgeSetNull(
                childRole,
                childState,
                isSubset: false
            ),

            FkDeleteAction.SetNullCols => ComputeSweepPurgeSetNull(
                childRole,
                childState,
                isSubset: true
            ),

            FkDeleteAction.Cascade => ComputeSweepPurgeCascade(childRole, childState),

            FkDeleteAction.Restrict or FkDeleteAction.NoAction =>
                ComputeSweepPurgeRestrictOrNoAction(childRole, childState),

            _ => throw new ArgumentOutOfRangeException(nameof(fkAction), fkAction, null),
        };
    }

    private static FkExpectedOutcome ComputeSweepPurgeSetNull(
        FkNodeRole childRole,
        FkChildState childState,
        bool isSubset
    )
    {
        var childPostState = (childState, childRole, isSubset) switch
        {
            (FkChildState.Due, FkNodeRole.RetainedPurge, _) => FkRowPostState.Purged,
            (FkChildState.Due, FkNodeRole.RetainedAnonymise, false) =>
                FkRowPostState.AnonymisedAndFkNulled,
            (FkChildState.Due, FkNodeRole.RetainedAnonymise, true) =>
                FkRowPostState.AnonymisedAndFkSubsetNulled,
            (FkChildState.Due, FkNodeRole.RetainedSoftDelete, false) =>
                FkRowPostState.SoftDeletedAndFkNulled,
            (FkChildState.Due, FkNodeRole.RetainedSoftDelete, true) =>
                FkRowPostState.SoftDeletedAndFkSubsetNulled,
            (_, _, false) => FkRowPostState.FkNulled,
            (_, _, true) => FkRowPostState.FkSubsetNulled,
        };

        return new FkExpectedOutcome(
            FkRowPostState.Purged,
            childPostState,
            ExpectCh001: false,
            ExpectParentBlocked: false,
            ExpectHostDeleteProtected: false
        );
    }

    private static FkExpectedOutcome ComputeSweepPurgeCascade(
        FkNodeRole childRole,
        FkChildState childState
    )
    {
        if (!IsRetained(childRole))
        {
            // Unmarked or Exempt child cascades away when its due parent is purged.
            return new FkExpectedOutcome(
                FkRowPostState.Purged,
                FkRowPostState.Purged,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: false
            );
        }

        if (childState == FkChildState.Due && childRole == FkNodeRole.RetainedPurge)
        {
            // Due retained-purge child retires child-first by its own decision, then parent purges.
            return new FkExpectedOutcome(
                FkRowPostState.Purged,
                FkRowPostState.Purged,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: false
            );
        }

        // A retained row is never wiped out by a database CASCADE without its own purge decision:
        // NotDue and Held children survive; due Anonymise/SoftDelete children retire in place and
        // still reference the parent, so the parent purge must be blocked.
        var childPostState =
            childState == FkChildState.Due ? StrategyPostState(childRole) : FkRowPostState.Survives;

        return new FkExpectedOutcome(
            FkRowPostState.Survives,
            childPostState,
            ExpectCh001: false,
            ExpectParentBlocked: true,
            ExpectHostDeleteProtected: false
        );
    }

    private static FkExpectedOutcome ComputeSweepPurgeRestrictOrNoAction(
        FkNodeRole childRole,
        FkChildState childState
    )
    {
        if (childState == FkChildState.Due && childRole == FkNodeRole.RetainedPurge)
        {
            // Due retained-purge child retires child-first, clearing the FK reference before
            // parent purge.
            return new FkExpectedOutcome(
                FkRowPostState.Purged,
                FkRowPostState.Purged,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: false
            );
        }

        var childPostState =
            childState == FkChildState.Due && IsRetained(childRole)
                ? StrategyPostState(childRole)
                : FkRowPostState.Survives;

        return new FkExpectedOutcome(
            FkRowPostState.Survives,
            childPostState,
            ExpectCh001: false,
            ExpectParentBlocked: true,
            ExpectHostDeleteProtected: false
        );
    }

    private static FkExpectedOutcome ComputeHostDelete(
        FkNodeRole childRole,
        FkDeleteAction fkAction,
        FkChildState childState
    ) =>
        fkAction switch
        {
            FkDeleteAction.Cascade when IsRetained(childRole) && childState == FkChildState.Held =>
            // Ruling 1: host delete cascading onto a held retained child must fail with CH001
            // on direct SQL DELETE and return HostDeleteOutcome.Protected via IHostDeleteGuard.
            new FkExpectedOutcome(
                FkRowPostState.Survives,
                FkRowPostState.Survives,
                ExpectCh001: true,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: true
            ),

            FkDeleteAction.Cascade
                when IsRetained(childRole) && childState == FkChildState.LegalMin =>
            // LegalMin is enforced by IHostDeleteGuard in C# rather than a DB hold-guard trigger,
            // so direct SQL DELETE cascades while IHostDeleteGuard protects Row 2.
            new FkExpectedOutcome(
                FkRowPostState.Purged,
                FkRowPostState.Purged,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: true
            ),

            FkDeleteAction.Cascade => new FkExpectedOutcome(
                FkRowPostState.Purged,
                FkRowPostState.Purged,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: false
            ),

            FkDeleteAction.Restrict or FkDeleteAction.NoAction => new FkExpectedOutcome(
                FkRowPostState.Survives,
                FkRowPostState.Survives,
                ExpectCh001: false,
                ExpectParentBlocked: true,
                ExpectHostDeleteProtected: false
            ),

            FkDeleteAction.SetNull => new FkExpectedOutcome(
                FkRowPostState.Purged,
                FkRowPostState.FkNulled,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: false
            ),

            FkDeleteAction.SetNullCols => new FkExpectedOutcome(
                FkRowPostState.Purged,
                FkRowPostState.FkSubsetNulled,
                ExpectCh001: false,
                ExpectParentBlocked: false,
                ExpectHostDeleteProtected: false
            ),

            _ => throw new ArgumentOutOfRangeException(nameof(fkAction), fkAction, null),
        };

    private static IReadOnlyList<FkChildState> GetChildStates(
        FkNodeRole childRole,
        FkNodeRole parentRole,
        FkTriggerAction trigger
    )
    {
        if (!IsRetained(childRole))
        {
            return [FkChildState.NotApplicable];
        }

        if (trigger == FkTriggerAction.HostDelete)
        {
            return
            [
                FkChildState.NotDue,
                FkChildState.Held,
                FkChildState.Due,
                FkChildState.LegalMin,
            ];
        }

        if (parentRole == FkNodeRole.RetainedPurge)
        {
            return [FkChildState.NotDue, FkChildState.Held, FkChildState.Due];
        }

        return [FkChildState.NotDue, FkChildState.Due];
    }

    private static FkRowPostState StrategyPostState(FkNodeRole role) =>
        role switch
        {
            FkNodeRole.RetainedPurge => FkRowPostState.Purged,
            FkNodeRole.RetainedAnonymise => FkRowPostState.Anonymised,
            FkNodeRole.RetainedSoftDelete => FkRowPostState.SoftDeleted,
            _ => throw new ArgumentOutOfRangeException(nameof(role), role, null),
        };

    private static string BuildCaseId(
        FkNodeRole childRole,
        FkDeleteAction fkAction,
        FkNodeRole parentRole,
        FkChildState childState,
        FkTriggerAction trigger
    ) =>
        $"fk-matrix/{ToSlug(trigger)}/{ToSlug(parentRole)}/{ToSlug(fkAction)}/{ToSlug(childRole)}/{ToSlug(childState)}";

    private static string BuildExclusionKey(
        FkNodeRole childRole,
        FkDeleteAction fkAction,
        FkNodeRole parentRole,
        FkTriggerAction trigger
    ) => $"fk-matrix/{ToSlug(trigger)}/{ToSlug(parentRole)}/{ToSlug(fkAction)}/{ToSlug(childRole)}";

    private static string ToSlug(FkNodeRole role) =>
        role switch
        {
            FkNodeRole.Unmarked => "unmarked",
            FkNodeRole.Exempt => "exempt",
            FkNodeRole.RetainedPurge => "retained-purge",
            FkNodeRole.RetainedAnonymise => "retained-anonymise",
            FkNodeRole.RetainedSoftDelete => "retained-soft-delete",
            _ => throw new ArgumentOutOfRangeException(nameof(role), role, null),
        };

    private static string ToSlug(FkDeleteAction action) =>
        action switch
        {
            FkDeleteAction.Cascade => "cascade",
            FkDeleteAction.Restrict => "restrict",
            FkDeleteAction.NoAction => "no-action",
            FkDeleteAction.SetNull => "set-null",
            FkDeleteAction.SetNullCols => "set-null-cols",
            _ => throw new ArgumentOutOfRangeException(nameof(action), action, null),
        };

    private static string ToSlug(FkTriggerAction trigger) =>
        trigger switch
        {
            FkTriggerAction.CohortSweep => "cohort-sweep",
            FkTriggerAction.HostDelete => "host-delete",
            _ => throw new ArgumentOutOfRangeException(nameof(trigger), trigger, null),
        };

    private static string ToSlug(FkChildState state) =>
        state switch
        {
            FkChildState.NotApplicable => "not-applicable",
            FkChildState.NotDue => "not-due",
            FkChildState.Held => "held",
            FkChildState.Due => "due",
            FkChildState.LegalMin => "legal-min",
            _ => throw new ArgumentOutOfRangeException(nameof(state), state, null),
        };
}
