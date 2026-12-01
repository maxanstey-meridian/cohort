namespace Cohort.Domain;

/// <summary>
/// Describes an entity explicitly exempted from retention via
/// <see cref="ExemptFromRetentionAttribute" />.
/// </summary>
/// <param name="ClrType">The CLR entity type.</param>
/// <param name="Reason">The exemption reason declared on the attribute.</param>
/// <param name="Tables">
/// The relational tables mapped to the entity, ordered by schema and table name.
/// </param>
public sealed record ExemptEntityDescriptor(
    Type ClrType,
    string Reason,
    IReadOnlyList<RetainedTableDescriptor> Tables
);
