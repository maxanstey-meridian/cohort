namespace Cohort.Domain;

/// <summary>
/// Describes a <see cref="RetainAttribute" />-decorated entity discovered from the compiled EF Core
/// model.
/// </summary>
/// <param name="EntityId">
/// The stable identifier declared by <see cref="RetentionEntityIdAttribute" />.
/// </param>
/// <param name="ClrType">The CLR entity type.</param>
/// <param name="Category">The retention category name declared on the entity.</param>
/// <param name="AnchorMember">
/// The CLR property name used as the retention anchor timestamp.
/// </param>
/// <param name="AnchorColumn">
/// The relational column name mapped to <paramref name="AnchorMember" />.
/// </param>
/// <param name="Tables">
/// The relational tables mapped to the entity, ordered by schema and table name.
/// </param>
/// <param name="Tenancy">Whether the entity is tenant-scoped or tenantless.</param>
/// <param name="AnonymisedColumns">
/// The distinct relational column names annotated for anonymisation, ordered ordinally.
/// </param>
/// <param name="ErasureSubjectKinds">
/// The distinct data-subject erasure kinds declared on the entity, ordered ordinally.
/// </param>
public sealed record RetainedEntityDescriptor(
    Guid EntityId,
    Type ClrType,
    string Category,
    string AnchorMember,
    string AnchorColumn,
    IReadOnlyList<RetainedTableDescriptor> Tables,
    RetentionTenancyScope Tenancy,
    IReadOnlyList<string> AnonymisedColumns,
    IReadOnlyList<string> ErasureSubjectKinds
)
{
    /// <summary>
    /// Whether the entity declares at least one data-subject erasure subject kind.
    /// </summary>
    public bool SupportsErasure => ErasureSubjectKinds.Count > 0;
}
