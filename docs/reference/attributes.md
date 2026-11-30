# Attributes Reference

Cohort defines nine marker attributes in `Cohort.Domain`. Every attribute is a `public sealed class` with `Inherited = false` and `AllowMultiple = false`.

## Class-Level Attributes (`AttributeTargets.Class`)

### `[Retain]`

Marks an EF Core entity type as governed by Cohort retention.

```csharp
[Retain(string category, string anchorMember)]
```

| Property | Type | Description |
|---|---|---|
| `Category` | `string` | Logical policy category passed to `IRetentionRuleProvider.ResolveAsync` in `RetentionResolutionContext.Category`. Must be non-empty and non-whitespace. |
| `AnchorMember` | `string` | Name of the mapped CLR property (typically `nameof(CreatedAt)`) whose value determines row age. Must resolve to a mapped property of type `DateTime`, `DateTimeOffset`, or `DateOnly` (or their nullable equivalents). |

### `[RetentionEntityId]`

Assigns a permanent, globally unique identifier to a retained entity.

```csharp
[RetentionEntityId(string id)]
```

| Property | Type | Description |
|---|---|---|
| `Id` | `string` | UUID string (parsed by readiness; missing, blank, empty `Guid.Empty`, malformed, or duplicate IDs fail readiness with `CohortReadinessException`). |

Use `RetentionEntityIds.Of<TEntity>()` to read the parsed `Guid` at runtime when constructing `RetainedRow` references for legal holds or `IHostDeleteGuard`. Never reuse or change a `[RetentionEntityId]` once holds or ledger entries exist.

### `[ExemptFromRetention]`

Documents that a mapped EF Core entity is intentionally excluded from retention.

```csharp
[ExemptFromRetention(string reason)]
```

| Property | Type | Description |
|---|---|---|
| `Reason` | `string` | Human-readable explanation for why the table is outside retention (for example, `"Static currency lookup table"`). |

Mutually exclusive with `[Retain]`: applying both to the same entity fails readiness with `CohortReadinessException`.

### `[RetentionTenantless]`

Marks a retained entity in a `MultiTenant` host as shared across tenants rather than owned by a single tenant.

```csharp
[RetentionTenantless]
```

Entities with `[RetentionTenantless]` are swept by `RetentionSweepRequest.Untenanted()` (and automatically included in a final tenantless pass by `AddCohortWorker` and `cohort dry-run`), and are excluded from tenanted sweeps. Mutually exclusive with `[RetentionTenant]`.

---

## Property-Level Attributes (`AttributeTargets.Property`)

### `[Anonymise]`

Marks a property on a retained entity for built-in redaction during `RetentionStrategy.Anonymise` sweeps and data-subject erasure.

```csharp
[Anonymise(AnonymiseMethod method, string? literal = null)]
```

| Property | Type | Description |
|---|---|---|
| `Method` | `AnonymiseMethod` | `AnonymiseMethod.Null`, `AnonymiseMethod.EmptyString`, or `AnonymiseMethod.FixedLiteral`. |
| `Literal` | `string?` | Replacement string when `Method` is `AnonymiseMethod.FixedLiteral`. Readiness refuses `FixedLiteral` with a `null` literal. |

### `[AnonymiseWith]`

Marks a property for redaction via a custom `IAnonymiseValueFactory` implementation.

```csharp
[AnonymiseWith(Type factoryType)]
```

| Property | Type | Description |
|---|---|---|
| `FactoryType` | `Type` | Concrete, non-abstract class implementing `IAnonymiseValueFactory`. Resolved via `IServiceProvider` or `ActivatorUtilities.CreateInstance`. |

### `[ErasureSubject]`

Marks a property as a subject identifier matched by `IRetentionErasure` and `IRetentionPreview.PreviewErasureAsync`.

```csharp
[ErasureSubject(string kind)]
```

| Property | Type | Description |
|---|---|---|
| `Kind` | `string` | Non-empty, non-whitespace subject kind (for example, `"customer"` or `"user"`), matched by `ErasureScope.For(kind, subject)`. |

Must only be placed on properties of retained entities (`[Retain]` in the entity's inheritance hierarchy).

### `[RetentionTenant]`

Designates a specific mapped `Guid`, `Guid?`, or `Guid`-converted property as the tenant key for an entity in `MultiTenant` mode when its property name differs from the default passed to `CohortOptionsBuilder.MultiTenant(string)`.

```csharp
[RetentionTenant]
```

At most one `[RetentionTenant]` property is allowed per entity, and it cannot be combined with `[RetentionTenantless]`.

### `[RetentionAnonymisedAt]`

Designates the nullable timestamp property used to track whether a row has already been anonymised and to stamp the anonymisation time.

```csharp
[RetentionAnonymisedAt]
```

Overrides `CohortOptions.AnonymisedAtPropertyName` for the entity on which it is declared.
