namespace Cohort.Domain;

/// <summary>
/// Provides context to an anonymisation value factory when generating a replacement value.
/// </summary>
/// <param name="EntityType">The CLR entity type being anonymised.</param>
/// <param name="MemberName">The CLR property name being anonymised.</param>
/// <param name="OriginalValue">
/// The original property value when requested by the factory's execution mode.
/// </param>
/// <param name="Now">The UTC timestamp of the retirement operation.</param>
/// <param name="TenantId">The optional tenant identifier owning the row.</param>
public sealed record AnonymiseValueContext(
    Type EntityType,
    string MemberName,
    object? OriginalValue,
    DateTimeOffset Now,
    Guid? TenantId
);
