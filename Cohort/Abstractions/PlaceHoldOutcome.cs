namespace Cohort.Application;

/// <summary>Represents the outcome of placing a hold on a retained row.</summary>
public enum PlaceHoldOutcome
{
    /// <summary>The hold was placed on the target row.</summary>
    Placed = 0,

    /// <summary>The target row could not be found.</summary>
    RowNotFound = 1,

    /// <summary>A hold with the specified identifier already exists.</summary>
    HoldIdInUse = 2,
}
