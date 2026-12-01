using Microsoft.EntityFrameworkCore;

namespace Cohort.Migrations;

/// <summary>EF Core model builder extensions for Cohort metadata and ledger tables.</summary>
public static class CohortModelBuilderExtensions
{
    /// <summary>Configures Cohort's internal tables on the host EF Core model.</summary>
    public static ModelBuilder ConfigureCohortTables(
        this ModelBuilder modelBuilder,
        string? schema = null
    )
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        var resolvedSchema = CohortTableSchema.NormalizeSchema(schema, nameof(schema));

        modelBuilder.HasAnnotation(CohortTableSchema.SchemaAnnotationKey, resolvedSchema);

        modelBuilder.Entity<CohortTableSchema.CohortRetentionHoldRecord>(entity =>
        {
            entity.ToTable(CohortTableSchema.RetentionHoldsTable, resolvedSchema);

            entity
                .Property<Guid>("hold_id")
                .HasColumnName("hold_id")
                .HasColumnType("uuid")
                .ValueGeneratedNever()
                .IsRequired();
            entity
                .Property<Guid>("entity_id")
                .HasColumnName("entity_id")
                .HasColumnType("uuid")
                .IsRequired();
            entity
                .Property<string>("record_key")
                .HasColumnName("record_key")
                .HasColumnType("text")
                .IsRequired();
            entity
                .Property<Guid?>("tenant_id")
                .HasColumnName("tenant_id")
                .HasColumnType("uuid")
                .IsRequired(false);
            entity
                .Property<string>("reason")
                .HasColumnName("reason")
                .HasColumnType("text")
                .IsRequired();
            entity
                .Property<DateTimeOffset>("created_at")
                .HasColumnName("created_at")
                .HasColumnType("timestamptz")
                .IsRequired();
            entity
                .Property<DateTimeOffset?>("expires_at")
                .HasColumnName("expires_at")
                .HasColumnType("timestamptz")
                .IsRequired(false);
            entity
                .Property<DateTimeOffset?>("removed_at")
                .HasColumnName("removed_at")
                .HasColumnType("timestamptz")
                .IsRequired(false);

            entity.HasKey("hold_id");
            entity
                .HasIndex("entity_id", "record_key")
                .HasDatabaseName(CohortTableSchema.RetentionHoldsActiveIndexName)
                .HasFilter("removed_at IS NULL");
        });

        modelBuilder.Entity<CohortTableSchema.CohortRetentionRunRecord>(entity =>
        {
            entity.ToTable(CohortTableSchema.RetentionRunsTable, resolvedSchema);

            entity
                .Property<Guid>("run_id")
                .HasColumnName("run_id")
                .HasColumnType("uuid")
                .ValueGeneratedNever()
                .IsRequired();
            entity
                .Property<Guid?>("tenant_id")
                .HasColumnName("tenant_id")
                .HasColumnType("uuid")
                .IsRequired(false);
            entity
                .Property<string>("run_kind")
                .HasColumnName("run_kind")
                .HasColumnType("text")
                .IsRequired();
            entity
                .Property<string>("status")
                .HasColumnName("status")
                .HasColumnType("text")
                .IsRequired();
            entity
                .Property<DateTimeOffset>("started_at")
                .HasColumnName("started_at")
                .HasColumnType("timestamptz")
                .IsRequired();
            entity
                .Property<DateTimeOffset?>("completed_at")
                .HasColumnName("completed_at")
                .HasColumnType("timestamptz")
                .IsRequired(false);

            entity.HasKey("run_id");
        });

        modelBuilder.Entity<CohortTableSchema.CohortRetentionRunEntitySummaryRecord>(entity =>
        {
            entity.ToTable(CohortTableSchema.RetentionRunEntitySummariesTable, resolvedSchema);

            entity
                .Property<Guid>("run_id")
                .HasColumnName("run_id")
                .HasColumnType("uuid")
                .IsRequired();
            entity
                .Property<Guid>("entity_id")
                .HasColumnName("entity_id")
                .HasColumnType("uuid")
                .IsRequired();
            entity
                .Property<string>("category")
                .HasColumnName("category")
                .HasColumnType("text")
                .IsRequired();
            entity
                .Property<string>("strategy")
                .HasColumnName("strategy")
                .HasColumnType("text")
                .IsRequired();
            entity
                .Property<long>("affected")
                .HasColumnName("affected")
                .HasColumnType("bigint")
                .IsRequired();
            entity
                .Property<long>("held")
                .HasColumnName("held")
                .HasColumnType("bigint")
                .IsRequired();
            entity
                .Property<long>("blocked")
                .HasColumnName("blocked")
                .HasColumnType("bigint")
                .IsRequired();
            entity
                .Property<long>("deferred")
                .HasColumnName("deferred")
                .HasColumnType("bigint")
                .IsRequired();
            entity
                .Property<long>("null_anchor")
                .HasColumnName("null_anchor")
                .HasColumnType("bigint")
                .IsRequired();

            entity.HasKey("run_id", "entity_id");
            entity
                .HasOne<CohortTableSchema.CohortRetentionRunRecord>()
                .WithMany()
                .HasForeignKey("run_id");
        });

        modelBuilder.Entity<CohortTableSchema.CohortRetentionRunRowRecord>(entity =>
        {
            entity.ToTable(CohortTableSchema.RetentionRunRowsTable, resolvedSchema);

            entity
                .Property<Guid>("run_id")
                .HasColumnName("run_id")
                .HasColumnType("uuid")
                .IsRequired();
            entity
                .Property<Guid>("entity_id")
                .HasColumnName("entity_id")
                .HasColumnType("uuid")
                .IsRequired();
            entity
                .Property<string>("record_key")
                .HasColumnName("record_key")
                .HasColumnType("text")
                .IsRequired();

            entity.HasKey("run_id", "entity_id", "record_key");
            entity
                .HasOne<CohortTableSchema.CohortRetentionRunRecord>()
                .WithMany()
                .HasForeignKey("run_id");
        });

        return modelBuilder;
    }
}
