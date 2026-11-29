using System.Diagnostics.CodeAnalysis;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Modules.Registry.Contracts;
using Cohort.Modules.Retention.Application.Ports;

namespace Cohort.Modules.Retention.Application;

/// <summary>
/// Validates anonymisation markers, update hooks, and value-factory registrations for an entity
/// and builds an <see cref="AnonymiseEntityWorkItem"/> shared by both sweeps and data-subject
/// erasure.
/// </summary>
internal static class AnonymiseWorkItemBuilder
{
    internal static bool TryBuild(
        RetainedEntityMetadata entity,
        DateTimeOffset effectiveCutoffUtc,
        DateOnly effectiveCutoffDate,
        Guid? scopedTenantId,
        DateTimeOffset asOf,
        TimeZoneInfo timeZone,
        CohortOptions options,
        IAnonymiseValueFactoryResolver factoryResolver,
        List<string> entityFailures,
        [NotNullWhen(true)] out AnonymiseEntityWorkItem? workItem,
        ErasureFilter? erasureFilter = null,
        bool recordRowKeys = true
    )
    {
        workItem = null;

        var anonymisedAtPropertyName = entity.AnonymisedAtPropertyName
            ?? options.AnonymisedAtPropertyName;
        if (string.IsNullOrWhiteSpace(anonymisedAtPropertyName))
        {
            entityFailures.Add(
                $"Anonymise strategy for entity '{entity.EntityType.Name}' requires a [RetentionAnonymisedAt] property or configured AnonymisedAtPropertyName."
            );
            return false;
        }

        if (!HasMappedProperty(entity, anonymisedAtPropertyName))
        {
            entityFailures.Add(
                $"Anonymise marker property '{anonymisedAtPropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
            );
            return false;
        }

        IReadOnlyList<ColumnAssignment> hookAssignments = [];
        if (options.AnonymiseUpdateHook is { } hook)
        {
            hookAssignments = hook.GetAssignments(
                new ColumnAssignmentContext(
                    entity.EntityType,
                    entity.Category,
                    scopedTenantId,
                    asOf
                )
            ) ?? [];

            for (var i = 0; i < hookAssignments.Count; i++)
            {
                var assignment = hookAssignments[i];
                if (assignment is null || string.IsNullOrWhiteSpace(assignment.PropertyName))
                {
                    entityFailures.Add(
                        $"Anonymise update hook returned a column assignment with an empty property name for entity '{entity.EntityType.Name}'."
                    );
                    return false;
                }

                if (!HasMappedProperty(entity, assignment.PropertyName))
                {
                    entityFailures.Add(
                        $"Anonymise update hook property '{assignment.PropertyName}' is not mapped on entity '{entity.EntityType.Name}'."
                    );
                    return false;
                }
            }
        }

        var resolvedFactories = new Dictionary<Type, IAnonymiseValueFactory>();
        for (var i = 0; i < entity.AnonymiseMembers.Count; i++)
        {
            var member = entity.AnonymiseMembers[i];
            if (member.Kind != AnonymiseMemberKind.Factory)
            {
                continue;
            }

            if (member.FactoryType is null)
            {
                entityFailures.Add(
                    $"Anonymise member '{member.PropertyName}' on entity '{entity.EntityType.Name}' has no factory type configured."
                );
                return false;
            }

            if (resolvedFactories.ContainsKey(member.FactoryType))
            {
                continue;
            }

            try
            {
                resolvedFactories[member.FactoryType] = factoryResolver.Resolve(member.FactoryType);
            }
            catch (Exception ex)
            {
                entityFailures.Add(
                    $"Anonymise factory '{member.FactoryType.Name}' for member '{member.PropertyName}' on entity '{entity.EntityType.Name}' could not be resolved: {ex.Message}"
                );
                return false;
            }
        }

        workItem = new AnonymiseEntityWorkItem(
            entity,
            effectiveCutoffUtc,
            effectiveCutoffDate,
            anonymisedAtPropertyName,
            hookAssignments,
            timeZone,
            resolvedFactories,
            erasureFilter,
            recordRowKeys
        );
        return true;
    }

    internal static bool HasMappedProperty(RetainedEntityMetadata entity, string propertyName)
    {
        if (!entity.MappedProperties.ContainsKey(propertyName))
        {
            return false;
        }

        if (entity.MappingKind == EntityMappingKind.Tpc)
        {
            for (var i = 0; i < entity.PhysicalTables.Count; i++)
            {
                var target = entity.PhysicalTables[i];
                if (
                    target.MappedProperties is null
                    || !target.MappedProperties.ContainsKey(propertyName)
                )
                {
                    return false;
                }
            }
        }

        return true;
    }
}
