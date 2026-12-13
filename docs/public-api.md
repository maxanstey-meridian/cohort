# Cohort Public API Specification (v2 Baseline)

This document pins the public API surface of `Cohort` tracked by `Cohort/PublicAPI.Unshipped.txt` under `Microsoft.CodeAnalysis.PublicApiAnalyzers` (`RS0016` / `RS0017`). Every public type and extension method names its owning canonical oracle slice.

## Attributes (`Cohort.Domain`)

All 9 marker attributes are `public sealed class` types with `Inherited = false, AllowMultiple = false` and get-only properties.

### Class-level attributes (`AttributeTargets.Class`)

| Type | Signature | Owning Slice |
|---|---|---|
| `RetainAttribute` | `RetainAttribute(string category, string anchorMember)` → `string Category { get; }`, `string AnchorMember { get; }` | `readiness` |
| `RetentionEntityIdAttribute` | `RetentionEntityIdAttribute(string id)` → `string Id { get; }` (stored verbatim; missing, empty, or malformed GUIDs refused by readiness) | `readiness` |
| `ExemptFromRetentionAttribute` | `ExemptFromRetentionAttribute(string reason)` → `string Reason { get; }` | `readiness` |
| `RetentionTenantlessAttribute` | `RetentionTenantlessAttribute()` | `readiness` |

### Property-level attributes (`AttributeTargets.Property`)

| Type | Signature | Owning Slice |
|---|---|---|
| `AnonymiseAttribute` | `AnonymiseAttribute(AnonymiseMethod method, string? literal = null)` → `AnonymiseMethod Method { get; }`, `string? Literal { get; }` | `sweep-strategies` |
| `AnonymiseWithAttribute` | `AnonymiseWithAttribute(Type factoryType)` → `Type FactoryType { get; }` | `sweep-strategies` |
| `ErasureSubjectAttribute` | `ErasureSubjectAttribute(string kind)` → `string Kind { get; }` (stored verbatim; empty/whitespace refused by readiness) | `erasure` |
| `RetentionTenantAttribute` | `RetentionTenantAttribute()` | `readiness` |
| `RetentionAnonymisedAtAttribute` | `RetentionAnonymisedAtAttribute()` | `sweep-strategies` |

## Enums

| Type | Namespace | Members | Owning Slice |
|---|---|---|---|
| `RetentionStrategy` | `Cohort.Domain` | `Purge`, `SoftDelete`, `Anonymise` | `sweep-strategies` |
| `AnonymiseMethod` | `Cohort.Domain` | `Null`, `EmptyString`, `FixedLiteral` | `sweep-strategies` |
| `AnonymiseFactoryExecutionMode` | `Cohort.Application` | `Static`, `PerRow`, `PerRowWithOriginalValue` | `sweep-strategies` |
| `PlaceHoldOutcome` | `Cohort.Application` | `Placed`, `RowNotFound`, `HoldIdInUse` | `holds` |
| `HostDeleteOutcome` | `Cohort.Application` | `Executed`, `Protected` | `host-delete` |
| `RetentionSystemWork` | `Cohort.Application` | `Readiness`, `TenantlessPass`, `TenantEnumeration` | `runtime` |
| `ErasureTransaction` | `Cohort.Application` | `Owned`, `Caller` | `erasure` |
| `TenancyMode` | `Cohort.Hosting` | `Unconfigured`, `SingleTenant`, `MultiTenant` | `readiness` |
| `RetentionTenancyScope` | `Cohort.Domain` | `TenantScoped`, `Tenantless` | `readiness` |
| `ErasureBlockReason` | `Cohort.Domain` | `[Flags]`: `None`, `Held`, `ForeignKeyBlocked`, `LegalMinRetained`, `EntityFailure` | `sweep-purge` |

## Ports (`Cohort.Application`)

| Port | Members | Owning Slice |
|---|---|---|
| `IRetentionHolds` | `Task<PlaceHoldOutcome> PlaceAsync(PlaceHoldRequest request, CancellationToken cancellationToken = default)`<br>`Task RemoveAsync(Guid holdId, TenantContext? tenant = null, CancellationToken cancellationToken = default)`<br>`Task<IReadOnlyList<RetentionHold>> ListActiveAsync(RetainedRow row, CancellationToken cancellationToken = default)` | `holds` |
| `IRetentionReadiness` | `Task EnsureReadyAsync(CancellationToken cancellationToken = default)` | `readiness` |
| `IRetentionInventory` | `RetentionInventorySnapshot GetSnapshot()` | `readiness` |
| `IRetentionSweep` | `Task<RetentionSweepResult> ExecuteAsync(RetentionSweepRequest request, CancellationToken cancellationToken = default)` | `sweep-purge` |
| `IRetentionPreview` | `Task<RetentionPreviewResult> PreviewSweepAsync(RetentionSweepRequest request, CancellationToken cancellationToken = default)`<br>`Task<RetentionPreviewResult> PreviewErasureAsync(RetentionErasureRequest request, CancellationToken cancellationToken = default)`<br>`Task<ErasureCheckResult> CheckErasureAsync(RetentionErasureRequest request, CancellationToken cancellationToken = default)` | `sweep-purge` |
| `IRetentionRuleProvider` | `Task<RetentionRule?> ResolveAsync(RetentionResolutionContext context, CancellationToken cancellationToken = default)` | `sweep-purge` |
| `IHostDeleteGuard` | `Task<HostDeleteOutcome> ExecuteAsync(IReadOnlyCollection<RetainedRow> rows, Func<CancellationToken, Task> deleteAction, TenantContext? tenant = null, CancellationToken cancellationToken = default)` | `host-delete` |
| `IRetentionErasure` | `Task<ErasureResult> ExecuteAsync(RetentionErasureRequest request, CancellationToken cancellationToken = default)` | `erasure` |
| `IRetentionExecutionScope` | `Task RunAsync(RetentionExecutionContext context, Func<Task> work, CancellationToken cancellationToken = default)` | `runtime` |
| `IRetentionTenantSource` | `Task<IReadOnlyList<TenantContext>> GetTenantsAsync(CancellationToken cancellationToken = default)` | `worker` |
| `IAnonymiseValueFactory` | `AnonymiseFactoryExecutionMode ExecutionMode { get; }`<br>`object? Create(AnonymiseValueContext context)` | `sweep-strategies` |
| `IRetentionStep<TEntity>` | `Task ExecuteAsync(TEntity row, RetirementStepContext context, CancellationToken cancellationToken = default)` | `sweep-strategies` |
| `ISoftDeleteWriter` | `string MarkerPropertyName { get; }`<br>`IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)` | `sweep-strategies` |
| `IAnonymiseUpdateHook` | `IReadOnlyList<ColumnAssignment> GetAssignments(ColumnAssignmentContext context)` | `sweep-strategies` |

## Registration and Migrations

### Hosting (`Cohort.Hosting`)

| Type / Member | Signature | Owning Slice |
|---|---|---|
| `CohortOptions` | `public sealed class CohortOptions` (internal constructor; get-only properties): `TenancyMode TenancyMode`, `string? TenantPropertyName`, `ISoftDeleteWriter? SoftDeleteWriter`, `string? AnonymisedAtPropertyName`, `IAnonymiseUpdateHook? AnonymiseUpdateHook`, `int BatchSize` (default `5000`), `TimeSpan LockTimeout` (default `5s`), `string? Schedule` (default `null`), `string TimeZone` (default `"UTC"`) | `readiness` |
| `CohortOptionsBuilder` | `public sealed class CohortOptionsBuilder` (all fluent methods return `CohortOptionsBuilder`): `SingleTenant()`, `MultiTenant(string tenantPropertyName)`, `SoftDelete(ISoftDeleteWriter writer)`, `SoftDeleteFlagAndTimestamp(string flagPropertyName, string deletedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null)`, `SoftDeleteTimestampOnly(string deletedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null)`, `Anonymise(string anonymisedAtPropertyName)`, `Anonymise(string anonymisedAtPropertyName, IAnonymiseUpdateHook? updateHook)`, `Anonymise(string anonymisedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>> extraAssignments)`, `BatchSize(int batchSize)`, `LockTimeout(TimeSpan lockTimeout)`, `Schedule(string schedule)`, `TimeZone(string timeZone)` | `readiness` |
| `RetentionExecutionScope` | `public static class RetentionExecutionScope` → `public static IRetentionExecutionScope Unisolated { get; }` | `runtime` |
| `ServiceCollectionExtensions.AddCohort<TContext>` | `public static IServiceCollection AddCohort<TContext>(this IServiceCollection services, Action<CohortOptionsBuilder> configure) where TContext : DbContext` | `readiness` |
| `ServiceCollectionExtensions.AddCohortWorker` | `public static IServiceCollection AddCohortWorker(this IServiceCollection services)` | `worker` |
| `ServiceCollectionExtensions.AddRetirementStep<TEntity, TStep>` | `public static IServiceCollection AddRetirementStep<TEntity, TStep>(this IServiceCollection services) where TStep : class, IRetentionStep<TEntity>` | `sweep-strategies` |

### Migrations (`Cohort.Migrations`)

| Type / Member | Signature | Owning Slice |
|---|---|---|
| `CohortModelBuilderExtensions.ConfigureCohortTables` | `public static ModelBuilder ConfigureCohortTables(this ModelBuilder modelBuilder, string? schema = null)` | `readiness` |
| `CohortMigrationBuilderExtensions.CreateCohortHoldGuard` | `public static MigrationBuilder CreateCohortHoldGuard(this MigrationBuilder migrationBuilder, string cohortSchema = "public")` | `holds` |
| `CohortMigrationBuilderExtensions.GuardHeldRows` | `public static MigrationBuilder GuardHeldRows(this MigrationBuilder migrationBuilder, string table, Guid entityId, string? schema = null, string cohortSchema = "public")` | `holds` |

## Data, Request, Result, and Exception Types

### Domain (`Cohort.Domain`)

| Type | Shape and Members | Owning Slice |
|---|---|---|
| `RetainedRow` | `public sealed record RetainedRow` (private constructor): `Guid EntityId`, `Guid? TenantId`, `IReadOnlyList<object> KeyValues`; `public static RetainedRow ForKey(Guid entityId, Guid? tenantId, params object[] keyValues)` | `readiness` |
| `RetentionEntityIds` | `public static class RetentionEntityIds` → `public static Guid Of<TEntity>()` | `readiness` |
| `RetainedTableDescriptor` | `public sealed record RetainedTableDescriptor(string Schema, string TableName)` | `readiness` |
| `RetainedEntityDescriptor` | `public sealed record RetainedEntityDescriptor(Guid EntityId, Type ClrType, string Category, string AnchorMember, string AnchorColumn, IReadOnlyList<RetainedTableDescriptor> Tables, RetentionTenancyScope Tenancy, IReadOnlyList<string> AnonymisedColumns, IReadOnlyList<string> ErasureSubjectKinds)` with computed `bool SupportsErasure` | `readiness` |
| `ExemptEntityDescriptor` | `public sealed record ExemptEntityDescriptor(Type ClrType, string Reason, IReadOnlyList<RetainedTableDescriptor> Tables)` | `readiness` |
| `RetentionCategoryInventory` | `public sealed record RetentionCategoryInventory(string Category, IReadOnlyList<RetainedEntityDescriptor> Entities, bool RequiresTenant)` | `readiness` |
| `RetentionCategoryCoverageReport` | `public sealed record RetentionCategoryCoverageReport(IReadOnlyList<string> UncoveredRegisteredCategories, IReadOnlyList<string> UnknownHostCategories)` with computed `bool IsComplete` | `readiness` |
| `RetentionInventorySnapshot` | `public sealed record RetentionInventorySnapshot(IReadOnlyList<RetentionCategoryInventory> Categories, IReadOnlyList<RetainedEntityDescriptor> Entities, IReadOnlyList<ExemptEntityDescriptor> ExemptEntities)` with `RetentionCategoryCoverageReport ValidateHostCategories(IEnumerable<string> knownCategories)` | `readiness` |
| `HoldGuard` | `public static class HoldGuard` → `public const string SqlState = "CH001"` | `holds` |
| `PlaceHoldRequest` | `public sealed record PlaceHoldRequest(Guid HoldId, RetainedRow Row, string Reason, DateTimeOffset? ExpiresAt = null)` | `holds` |
| `RetentionHold` | `public sealed record RetentionHold(Guid HoldId, RetainedRow Row, string Reason, DateTimeOffset CreatedAt, DateTimeOffset? ExpiresAt)` | `holds` |
| `TenantContext` | `public sealed record TenantContext(Guid id, string? jurisdiction = null, IReadOnlyDictionary<string, string>? tags = null)` with get-only `Guid Id`, `string? Jurisdiction`, `IReadOnlyDictionary<string, string> Tags` (empty when `tags` is null) | `sweep-purge` |
| `RetentionPeriod` | `public sealed record RetentionPeriod(int Years, int Months, int Days)` with static `Zero`, `FromDays(int)`, `FromMonths(int)`, `FromYears(int)` | `sweep-purge` |
| `RetentionResolutionContext` | `public sealed record RetentionResolutionContext(string Category, TenantContext? Tenant, DateTimeOffset Now)` | `sweep-purge` |
| `RetentionRule` | `public sealed record RetentionRule(RetentionPeriod Period, RetentionStrategy Strategy, RetentionPeriod? LegalMin = null)` | `sweep-purge` |
| `EntitySweepCount` | `public sealed record EntitySweepCount(Type EntityType, string Category, Guid? TenantId, RetentionStrategy Strategy, long Affected, long HeldCount, long SkippedCount, long NullAnchorCount, long RetainedCount, long DeferredCount, long BlockedCount)` | `sweep-purge` |
| `RetentionSweepResult` | `public sealed record RetentionSweepResult(Guid SweepId, DateTimeOffset StartedAt, DateTimeOffset CompletedAt, IReadOnlyList<EntitySweepCount> Counts, IReadOnlyList<string> EntityFailures)` | `sweep-purge` |
| `EntityPreviewCount` | `public sealed record EntityPreviewCount(Type EntityType, string Category, Guid? TenantId, RetentionStrategy Strategy, long WouldAffect, long HeldCount, long CurrentlyBlockedCount, long SkippedCount, long NullAnchorCount, long RetainedCount)` | `sweep-purge` |
| `RetentionPreviewResult` | `public sealed record RetentionPreviewResult(DateTimeOffset PreviewedAt, IReadOnlyList<EntityPreviewCount> Counts, IReadOnlyList<string> EntityFailures, IReadOnlyList<string> Caveats)` with computed `ErasureBlockReason ErasureBlockReasons` and `bool WouldCompleteErasure` | `sweep-purge` |
| `ErasureCheckResult` | `public sealed record ErasureCheckResult(DateTimeOffset CheckedAt, bool CanErase, ErasureBlockReason BlockReason, Type? BlockingEntityType, string? BlockingCategory, string? FailureMessage, IReadOnlyList<string> Caveats)` | `sweep-purge` |
| `AnonymiseValueContext` | `public sealed record AnonymiseValueContext(Type EntityType, string MemberName, object? OriginalValue, DateTimeOffset Now, Guid? TenantId)` | `sweep-strategies` |
| `RetirementStepContext` | `public sealed record RetirementStepContext(Guid SweepId, string Category, RetentionStrategy Strategy, Guid? TenantId, DateTimeOffset At)` | `sweep-strategies` |
| `ColumnAssignmentContext` | `public sealed record ColumnAssignmentContext(Type EntityType, string Category, Guid? TenantId, DateTimeOffset Now)` | `sweep-strategies` |
| `ColumnAssignment` | Closed `public abstract record ColumnAssignment` (private constructor, get-only `string PropertyName`) with nested sealed records `Set(string propertyName, object? value)` (get-only `object? Value`) and `Increment(string propertyName, int delta = 1)` (get-only `int Delta`) | `sweep-strategies` |
| `ErasureScope` | `public sealed record ErasureScope` (private constructor): `string Kind`, `object Subject`; `public static ErasureScope For(string kind, object subject)` | `erasure` |
| `ErasureResult` | `public sealed record ErasureResult(Guid SweepId, DateTimeOffset StartedAt, DateTimeOffset CompletedAt, ErasureScope Scope, IReadOnlyList<EntitySweepCount> Counts, IReadOnlyList<string> EntityFailures, bool Complete)` | `erasure` |

### Application (`Cohort.Application`)

| Type | Shape and Members | Owning Slice |
|---|---|---|
| `CohortReadinessException` | `public sealed class CohortReadinessException : Exception` → `IReadOnlyList<string> Errors { get; }`, `CohortReadinessException(IEnumerable<string> errors)` | `readiness` |
| `RetentionSweepRequest` | Closed `public abstract record RetentionSweepRequest` (private constructor, `DateTimeOffset? At`) with static `Tenanted(TenantContext tenant, DateTimeOffset? at = null)` → `TenantedRequest` (`TenantContext Tenant`), and `Untenanted(DateTimeOffset? at = null)` → `UntenantedRequest` | `sweep-purge` |
| `RetentionExecutionContext` | Closed `public abstract record RetentionExecutionContext` (private constructor) with nested sealed records `Tenant(Guid TenantId)` and `System(RetentionSystemWork Work)` | `runtime` |
| `RetentionErasureRequest` | Closed `public abstract record RetentionErasureRequest` (private constructor, `ErasureScope Scope`, `DateTimeOffset? At`, `ErasureTransaction Transaction`) with static `Tenanted(TenantContext tenant, ErasureScope scope, DateTimeOffset? at = null, ErasureTransaction transaction = ErasureTransaction.Owned)` → `TenantedRequest` (`TenantContext Tenant`), and `Untenanted(ErasureScope scope, DateTimeOffset? at = null, ErasureTransaction transaction = ErasureTransaction.Owned)` → `UntenantedRequest` | `erasure` |
| `SoftDeleteWriters` | `public static class SoftDeleteWriters`: `FlagAndTimestamp(string flagPropertyName, string deletedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null)`, `TimestampOnly(string deletedAtPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>>? extraAssignments = null)`, `Custom(string markerPropertyName, Func<ColumnAssignmentContext, IReadOnlyList<ColumnAssignment>> assignments)` | `sweep-strategies` |
