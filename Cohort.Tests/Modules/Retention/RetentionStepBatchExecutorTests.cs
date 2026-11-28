using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Infrastructure.Postgres;
using Cohort.Modules.Retention.Infrastructure;
using Cohort.Tests.Support.Postgres;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Cohort.Tests.Modules.Retention;

[Collection(PostgresCollection.Name)]
public sealed class RetentionStepBatchExecutorTests(PostgresContainerFixture postgres)
{
    [Fact]
    public void ServiceProviderAnonymiseValueFactoryResolver_ResolvesRegisteredAndUnregisteredFactories()
    {
        var registeredInstance = new RegisteredFactory();
        var services = new ServiceCollection();
        services.AddSingleton(registeredInstance);
        services.AddSingleton(new FactoryDependency("dep-prefix"));

        using var provider = services.BuildServiceProvider();
        var resolver = new ServiceProviderAnonymiseValueFactoryResolver(provider);

        var resolvedRegistered = resolver.Resolve(typeof(RegisteredFactory));
        resolvedRegistered.Should().BeSameAs(registeredInstance);

        var resolvedUnregistered = resolver.Resolve(typeof(UnregisteredFactory));
        resolvedUnregistered.Should().BeOfType<UnregisteredFactory>();
        var context = new AnonymiseValueContext(
            typeof(SinglePkItem),
            nameof(SinglePkItem.Label),
            "orig",
            DateTimeOffset.UtcNow,
            null
        );
        resolvedUnregistered.Create(context).Should().Be("dep-prefix:orig");

        var invalidAct = () => resolver.Resolve(typeof(string));
        invalidAct.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task LoadEntitiesKeyedAsync_HandlesSinglePkCompositePkValueConvertersIgnoredFiltersAndTpcIsolation()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await context.Database.EnsureCreatedAsync();

        var key1 = new TypedItemId(Guid.Parse("00000000-0000-0000-0000-000000000001"));
        var key2 = new TypedItemId(Guid.Parse("00000000-0000-0000-0000-000000000002"));
        var key3 = new TypedItemId(Guid.Parse("00000000-0000-0000-0000-000000000003"));

        context.SinglePkItems.AddRange(
            new SinglePkItem
            {
                Id = key3,
                Label = "third",
                IsHidden = true,
            },
            new SinglePkItem
            {
                Id = key1,
                Label = "first",
                IsHidden = false,
            },
            new SinglePkItem
            {
                Id = key2,
                Label = "second",
                IsHidden = true,
            }
        );

        context.CompositePkItems.AddRange(
            new CompositePkItem
            {
                Partition = new PartitionCode("B"),
                Sequence = 2,
                Note = "B-2",
            },
            new CompositePkItem
            {
                Partition = new PartitionCode("A"),
                Sequence = 1,
                Note = "A-1",
            },
            new CompositePkItem
            {
                Partition = new PartitionCode("A"),
                Sequence = 2,
                Note = "A-2-not-selected",
            },
            new CompositePkItem
            {
                Partition = new PartitionCode("B"),
                Sequence = 1,
                Note = "B-1-not-selected",
            }
        );

        context.TpcAlphas.Add(new TpcAlpha { Id = 42, AlphaPayload = "alpha-42" });
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        context.TpcBetas.Add(new TpcBeta { Id = 42, BetaPayload = "beta-42" });
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var executor = new RetentionStepBatchExecutor([]);
        executor.HasSteps(typeof(SinglePkItem)).Should().BeFalse();

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(5)
        );

        // Empty PK list fast-returns empty without querying.
        var empty = await executor.LoadEntitiesKeyedAsync(context, uow, typeof(SinglePkItem), []);
        empty.Should().BeEmpty();
        context.Database.CurrentTransaction.Should().BeNull();

        // Single PK with ValueConverter, custom column name, IgnoreQueryFilters, and AsNoTracking.
        var loadedSingle = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(SinglePkItem),
            [("k3", [key3.Value]), ("k1", [key1.Value])]
        );
        context.Database.CurrentTransaction.Should().BeNull();
        context.ChangeTracker.Entries().Should().BeEmpty();

        loadedSingle.Should().HaveCount(2);
        loadedSingle
            .Select(x => (SinglePkItem)x.Entity)
            .Select(x => (x.Id, x.Label, x.IsHidden))
            .Should()
            .Equal((key1, "first", false), (key3, "third", true));

        // Composite PK with ValueConverter and custom column names: must not match cross-product.
        var loadedComposite = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(CompositePkItem),
            [("B-2", ["B", 2]), ("A-1", ["A", 1])]
        );
        context.Database.CurrentTransaction.Should().BeNull();

        loadedComposite.Should().HaveCount(2);
        loadedComposite
            .Select(x => (CompositePkItem)x.Entity)
            .Select(x => (x.Partition.Value, x.Sequence, x.Note))
            .Should()
            .Equal(("A", 1, "A-1"), ("B", 2, "B-2"));

        // TPC concrete-table isolation: PK 42 exists in both TpcAlpha and TpcBeta.
        var loadedAlpha = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(TpcAlpha),
            [("alpha-42", [42])]
        );
        loadedAlpha.Should().ContainSingle();
        loadedAlpha[0]
            .Entity.Should()
            .BeOfType<TpcAlpha>()
            .Which.AlphaPayload.Should()
            .Be("alpha-42");

        await uow.CommitAsync();
    }

    [Fact]
    public async Task ExecuteStepsAsync_EnlistsOwnedTransactionCleanly_AndRunsStepsInRegistrationOrder()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await context.Database.EnsureCreatedAsync();

        var trace = new List<string>();
        var step1 = new RecordingOutboxStep(context, "step-1", trace);
        var step2 = new RecordingOutboxStep(context, "step-2", trace);

        var executor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<SinglePkItem, RecordingOutboxStep>(step1),
            new TypedRetentionStepExecutor<SinglePkItem, RecordingOutboxStep>(step2),
        ]);

        executor.HasSteps(typeof(SinglePkItem)).Should().BeTrue();
        executor.HasSteps(typeof(CompositePkItem)).Should().BeFalse();

        var item1 = new SinglePkItem
        {
            Id = new TypedItemId(Guid.NewGuid()),
            Label = "one",
            IsHidden = false,
        };
        var item2 = new SinglePkItem
        {
            Id = new TypedItemId(Guid.NewGuid()),
            Label = "two",
            IsHidden = false,
        };
        var stepContext = new RetirementStepContext(
            Guid.NewGuid(),
            "items",
            RetentionStrategy.SoftDelete,
            null,
            new DateTimeOffset(2026, 4, 15, 12, 0, 0, TimeSpan.Zero)
        );

        // Commit path: outbox rows are invisible to a second connection until CommitAsync.
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        await using (
            var uow = await PostgresUnitOfWork.BeginAsync(context, lease, TimeSpan.FromSeconds(5))
        )
        {
            await executor.ExecuteStepsAsync(
                context,
                uow,
                typeof(SinglePkItem),
                [item1, item2],
                stepContext
            );

            // Transaction must be detached from DbContext after ExecuteStepsAsync returns.
            context.Database.CurrentTransaction.Should().BeNull();

            // Uncommitted writes must not be visible to an independent connection.
            (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(0);

            await uow.CommitAsync();
        }

        trace.Should().Equal("step-1:one", "step-2:one", "step-1:two", "step-2:two");
        (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(4);

        // Rollback path: outbox writes made inside steps roll back with the unit of work.
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        await using (
            var uow = await PostgresUnitOfWork.BeginAsync(context, lease, TimeSpan.FromSeconds(5))
        )
        {
            await executor.ExecuteStepsAsync(
                context,
                uow,
                typeof(SinglePkItem),
                [item1],
                stepContext
            );
            context.Database.CurrentTransaction.Should().BeNull();
            await uow.RollbackAsync();
        }

        (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(4);

        // Caller-owned EF transaction path: CurrentTransaction is preserved and not detached.
        await using var callerTx = await context.Database.BeginTransactionAsync();
        await using (var lease = await CohortConnectionLease.AcquireAsync(context))
        await using (
            var uow = await PostgresUnitOfWork.BeginAsync(context, lease, TimeSpan.FromSeconds(5))
        )
        {
            await executor.ExecuteStepsAsync(
                context,
                uow,
                typeof(SinglePkItem),
                [item1],
                stepContext
            );
            context.Database.CurrentTransaction.Should().BeSameAs(callerTx);
            await uow.CommitAsync();
        }

        await callerTx.RollbackAsync();
        (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(4);
    }

    [Fact]
    public async Task LoadEntitiesKeyedAsync_CompositePk_MatchesExactTuplesWithoutCrossProduct()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using (var setupContext = CreateDbContext(db.MigratorConnectionString))
        {
            await setupContext.Database.EnsureCreatedAsync();

            setupContext.CompositePkItems.AddRange(
                new CompositePkItem
                {
                    Partition = new PartitionCode("A"),
                    Sequence = 1,
                    Note = "A-1",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("A"),
                    Sequence = 2,
                    Note = "A-2-cross",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("B"),
                    Sequence = 1,
                    Note = "B-1-cross",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("B"),
                    Sequence = 2,
                    Note = "B-2",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("C"),
                    Sequence = 10,
                    Note = "C-10",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("C"),
                    Sequence = 20,
                    Note = "C-20-cross",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("D"),
                    Sequence = 10,
                    Note = "D-10-cross",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("D"),
                    Sequence = 20,
                    Note = "D-20",
                },
                new CompositePkItem
                {
                    Partition = new PartitionCode("E"),
                    Sequence = 30,
                    Note = "E-30",
                }
            );

            await setupContext.SaveChangesAsync();
        }

        var capture = new StatementLogCapture(postgres);
        var capturedConnectionString = capture.BuildCapturedConnectionString(
            db.MigratorConnectionString
        );

        await using var context = CreateDbContext(capturedConnectionString);
        var executor = new RetentionStepBatchExecutor([]);

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(5)
        );

        var batch1 = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(CompositePkItem),
            [("B-2", ["B", 2]), ("A-1", ["A", 1])]
        );
        batch1
            .Select(x => (CompositePkItem)x.Entity)
            .Select(x => (x.Partition.Value, x.Sequence, x.Note))
            .Should()
            .Equal(("A", 1, "A-1"), ("B", 2, "B-2"));

        var batch2 = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(CompositePkItem),
            [("E-30", ["E", 30]), ("C-10", ["C", 10]), ("D-20", ["D", 20])]
        );
        batch2
            .Select(x => (CompositePkItem)x.Entity)
            .Select(x => (x.Partition.Value, x.Sequence, x.Note))
            .Should()
            .Equal(("C", 10, "C-10"), ("D", 20, "D-20"), ("E", 30, "E-30"));

        await uow.CommitAsync();

        var statements = await capture.ReadStatementsAsync();
        var compositeSelects = statements
            .Where(s => s.Contains("composite_pk_items", StringComparison.Ordinal))
            .ToList();

        compositeSelects.Should().HaveCount(2);
        foreach (var sql in compositeSelects)
        {
            sql.Should().NotContain("= ANY");
            sql.Should().Contain(" AND ");
            sql.Should().Contain(" OR ");
            sql.Should().Contain("$1");
            sql.Should().NotContain("'A'");
            sql.Should().NotContain("'B'");
            sql.Should().NotContain("'C'");
            sql.Should().NotContain("'D'");
            sql.Should().NotContain("'E'");
        }
    }

    [Fact]
    public async Task LoadEntitiesKeyedAsync_CompositePk_ChunksOver100TuplesAndPreservesGlobalPkOrderWithoutCrossProduct()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        const int totalRequested = 125;

        await using (var setupContext = CreateDbContext(db.MigratorConnectionString))
        {
            await setupContext.Database.EnsureCreatedAsync();

            for (var i = 1; i <= totalRequested; i++)
            {
                var partition = $"P{i:D3}";
                setupContext.CompositePkItems.Add(
                    new CompositePkItem
                    {
                        Partition = new PartitionCode(partition),
                        Sequence = i,
                        Note = $"target-{i:D3}",
                    }
                );

                // Cross-product decoys: same Partition with a different requested Sequence.
                var crossSequence = i == totalRequested ? 1 : i + 1;
                setupContext.CompositePkItems.Add(
                    new CompositePkItem
                    {
                        Partition = new PartitionCode(partition),
                        Sequence = crossSequence,
                        Note = $"cross-{i:D3}-{crossSequence:D3}",
                    }
                );
            }

            await setupContext.SaveChangesAsync();
        }

        var capture = new StatementLogCapture(postgres);
        var capturedConnectionString = capture.BuildCapturedConnectionString(
            db.MigratorConnectionString
        );

        await using var context = CreateDbContext(capturedConnectionString);
        var executor = new RetentionStepBatchExecutor([]);

        // Deliberately supply the 125 tuples out of order (descending interleaved).
        var unsortedInput = Enumerable
            .Range(1, totalRequested)
            .OrderByDescending(i => i % 2)
            .ThenByDescending(i => i)
            .Select(i => ($"rk-{i:D3}", new object[] { $"P{i:D3}", i }))
            .ToList();

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(5)
        );

        var loaded = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(CompositePkItem),
            unsortedInput
        );
        await uow.CommitAsync();

        var expected = Enumerable
            .Range(1, totalRequested)
            .Select(i => ($"rk-{i:D3}", $"P{i:D3}", i, $"target-{i:D3}"))
            .ToList();

        loaded.Should().HaveCount(totalRequested);
        loaded
            .Select(x =>
            {
                var item = (CompositePkItem)x.Entity;
                return (x.RecordKey, item.Partition.Value, item.Sequence, item.Note);
            })
            .Should()
            .Equal(expected);

        var statements = await capture.ReadStatementsAsync();
        var compositeSelects = statements
            .Where(s => s.Contains("composite_pk_items", StringComparison.Ordinal))
            .ToList();

        compositeSelects.Should().HaveCount(2);
        foreach (var sql in compositeSelects)
        {
            sql.Should().NotContain("= ANY");
            sql.Should().Contain(" AND ");
            sql.Should().Contain(" OR ");
        }
    }

    [Fact]
    public async Task LoadEntitiesKeyedAsync_CompositePk_Over100Tuples_PreservesPostgresCollationAndNonComparableValueConverterOrder()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        string[] prefixes = ["b", "B", "a", "A"];
        const int perGroup = 15; // 4 prefixes * 2 enum values * 15 = 120 rows (> 100 chunk size)

        var allTargetKeys = new List<(string Partition, ReversedOrderKind Kind, int Seq)>();
        await using (var setupContext = CreateDbContext(db.MigratorConnectionString))
        {
            await setupContext.Database.EnsureCreatedAsync();

            foreach (var prefix in prefixes)
            {
                foreach (var kind in new[] { ReversedOrderKind.Beta, ReversedOrderKind.Alpha })
                {
                    for (var seq = 1; seq <= perGroup; seq++)
                    {
                        var partValue = $"{prefix}{seq:D2}";
                        allTargetKeys.Add((partValue, kind, seq));
                        setupContext.CollatedCompositePkItems.Add(
                            new CollatedCompositePkItem
                            {
                                Partition = new OpaquePartitionKey(partValue),
                                Kind = kind,
                                Sequence = seq,
                                Note = $"target-{partValue}-{kind}-{seq:D2}",
                            }
                        );

                        // Cross-product decoy with a non-requested sequence.
                        setupContext.CollatedCompositePkItems.Add(
                            new CollatedCompositePkItem
                            {
                                Partition = new OpaquePartitionKey(partValue),
                                Kind = kind,
                                Sequence = seq + 1000,
                                Note = $"decoy-{partValue}-{kind}-{seq:D2}",
                            }
                        );
                    }
                }
            }

            await setupContext.SaveChangesAsync();
        }

        // Ground-truth PostgreSQL collation order from the table itself.
        var postgresOrder = new List<(string Partition, string Kind, int Seq)>();
        await using (var conn = new NpgsqlConnection(db.MigratorConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                """
                SELECT part_key, kind_name, seq_num
                FROM collated_composite_pk_items
                WHERE seq_num <= 100
                ORDER BY part_key, kind_name, seq_num;
                """,
                conn
            );
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                postgresOrder.Add((reader.GetString(0), reader.GetString(1), reader.GetInt32(2)));
            }
        }

        postgresOrder.Should().HaveCount(120);

        // Sanity check: PostgreSQL und-x-icu + Enum-to-string order differs from C# Ordinal +
        // Enum int order.
        var ordinalOrder = allTargetKeys
            .OrderBy(k => k.Partition, StringComparer.Ordinal)
            .ThenBy(k => (int)k.Kind)
            .ThenBy(k => k.Seq)
            .Select(k => (k.Partition, k.Kind.ToString(), k.Seq))
            .ToList();
        postgresOrder.Should().NotEqual(ordinalOrder);

        var unsortedInput = allTargetKeys
            .OrderByDescending(k => k.Seq)
            .ThenByDescending(k => k.Partition, StringComparer.Ordinal)
            .ThenBy(k => (int)k.Kind)
            .Select(k =>
                (
                    $"rk-{k.Partition}-{k.Kind}-{k.Seq:D2}",
                    new object[] { k.Partition, k.Kind.ToString(), k.Seq }
                )
            )
            .ToList();

        await using var context = CreateDbContext(db.MigratorConnectionString);
        var executor = new RetentionStepBatchExecutor([]);

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(5)
        );

        var loaded = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(CollatedCompositePkItem),
            unsortedInput
        );

        loaded
            .Select(x =>
            {
                var item = (CollatedCompositePkItem)x.Entity;
                return (item.Partition.Value, item.Kind.ToString(), item.Sequence);
            })
            .Should()
            .Equal(postgresOrder);

        await uow.CommitAsync();
    }

    [Fact]
    public async Task LoadEntitiesKeyedAsync_CompositePk_Over100Tuples_HandlesUnconvertedIntAndByteEnums()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        const int perGroup = 30; // 2 int-enum values * 2 byte-enum values * 30 = 120 rows (> 100 chunk size)

        var allTargetKeys =
            new List<(UnconvertedIntKind Kind, UnconvertedByteKind SubKind, int Seq)>();
        await using (var setupContext = CreateDbContext(db.MigratorConnectionString))
        {
            await setupContext.Database.EnsureCreatedAsync();

            foreach (var kind in new[] { UnconvertedIntKind.Second, UnconvertedIntKind.First })
            {
                foreach (var subKind in new[] { UnconvertedByteKind.High, UnconvertedByteKind.Low })
                {
                    for (var seq = 1; seq <= perGroup; seq++)
                    {
                        allTargetKeys.Add((kind, subKind, seq));
                        setupContext.EnumCompositePkItems.Add(
                            new EnumCompositePkItem
                            {
                                Kind = kind,
                                SubKind = subKind,
                                Sequence = seq,
                                Note = $"target-{kind}-{subKind}-{seq:D2}",
                            }
                        );

                        // Cross-product decoy with a non-requested sequence.
                        setupContext.EnumCompositePkItems.Add(
                            new EnumCompositePkItem
                            {
                                Kind = kind,
                                SubKind = subKind,
                                Sequence = seq + 1000,
                                Note = $"decoy-{kind}-{subKind}-{seq:D2}",
                            }
                        );
                    }
                }
            }

            await setupContext.SaveChangesAsync();
        }

        // Supply raw PostgreSQL provider values (int for integer, short for smallint) out of order.
        var unsortedInput = allTargetKeys
            .OrderByDescending(k => k.Seq)
            .ThenByDescending(k => (int)k.Kind)
            .ThenByDescending(k => (byte)k.SubKind)
            .Select(k =>
                (
                    $"rk-{k.Kind}-{k.SubKind}-{k.Seq:D2}",
                    new object[] { (int)k.Kind, (short)k.SubKind, k.Seq }
                )
            )
            .ToList();

        var expectedOrder = allTargetKeys
            .OrderBy(k => (int)k.Kind)
            .ThenBy(k => (byte)k.SubKind)
            .ThenBy(k => k.Seq)
            .Select(k => (k.Kind, k.SubKind, k.Seq, $"target-{k.Kind}-{k.SubKind}-{k.Seq:D2}"))
            .ToList();

        await using var context = CreateDbContext(db.MigratorConnectionString);
        var executor = new RetentionStepBatchExecutor([]);

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(5)
        );

        var loaded = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(EnumCompositePkItem),
            unsortedInput
        );
        await uow.CommitAsync();

        loaded.Should().HaveCount(120);
        loaded
            .Select(x =>
            {
                var item = (EnumCompositePkItem)x.Entity;
                return (item.Kind, item.SubKind, item.Sequence, item.Note);
            })
            .Should()
            .Equal(expectedOrder);
    }

    [Fact]
    public async Task LoadEntitiesKeyedAsync_CompositePk_Over100Tuples_HandlesExplicitUshortConversion()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        const int perGroup = 60; // 2 ushort-converted values * 60 = 120 rows (> 100 chunk size)

        var allTargetKeys = new List<(UnconvertedIntKind Kind, int Seq)>();
        await using (var setupContext = CreateDbContext(db.MigratorConnectionString))
        {
            await setupContext.Database.EnsureCreatedAsync();

            foreach (var kind in new[] { UnconvertedIntKind.Second, UnconvertedIntKind.First })
            {
                for (var seq = 1; seq <= perGroup; seq++)
                {
                    allTargetKeys.Add((kind, seq));
                    setupContext.UshortConvertedCompositePkItems.Add(
                        new UshortConvertedCompositePkItem
                        {
                            Kind = kind,
                            Sequence = seq,
                            Note = $"target-{kind}-{seq:D2}",
                        }
                    );

                    // Cross-product decoy with a non-requested sequence.
                    setupContext.UshortConvertedCompositePkItems.Add(
                        new UshortConvertedCompositePkItem
                        {
                            Kind = kind,
                            Sequence = seq + 1000,
                            Note = $"decoy-{kind}-{seq:D2}",
                        }
                    );
                }
            }

            await setupContext.SaveChangesAsync();
        }

        // Supply raw PostgreSQL provider values (int for integer) out of order.
        var unsortedInput = allTargetKeys
            .OrderByDescending(k => k.Seq)
            .ThenByDescending(k => (int)k.Kind)
            .Select(k => ($"rk-{k.Kind}-{k.Seq:D2}", new object[] { (int)k.Kind, k.Seq }))
            .ToList();

        var expectedOrder = allTargetKeys
            .OrderBy(k => (ushort)k.Kind)
            .ThenBy(k => k.Seq)
            .Select(k => (k.Kind, k.Seq, $"target-{k.Kind}-{k.Seq:D2}"))
            .ToList();

        await using var context = CreateDbContext(db.MigratorConnectionString);
        var kindProp = context
            .Model.FindEntityType(typeof(UshortConvertedCompositePkItem))!
            .FindProperty(nameof(UshortConvertedCompositePkItem.Kind))!;
        kindProp.GetValueConverter().Should().NotBeNull();
        kindProp.GetValueConverter()!.ProviderClrType.Should().Be<ushort>();
        kindProp.FindTypeMapping()!.Converter!.ProviderClrType.Should().Be<int>();

        var executor = new RetentionStepBatchExecutor([]);

        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(5)
        );

        var loaded = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(UshortConvertedCompositePkItem),
            unsortedInput
        );
        await uow.CommitAsync();

        loaded.Should().HaveCount(120);
        loaded
            .Select(x =>
            {
                var item = (UshortConvertedCompositePkItem)x.Entity;
                return (item.Kind, item.Sequence, item.Note);
            })
            .Should()
            .Equal(expectedOrder);
    }

    [Fact]
    public void ConvertPkValue_CoercesTemporalTypes_WithAndWithoutValueConverters()
    {
        using var context = CreateDbContext("Host=localhost;Database=unused");
        var entityType = context.Model.FindEntityType(typeof(TemporalPkHolder))!;

        var dateOnlyProp = entityType.FindProperty(nameof(TemporalPkHolder.DateOnlyKey))!;
        var dateTimeUtcProp = entityType.FindProperty(nameof(TemporalPkHolder.DateTimeUtcKey))!;
        var dateTimeWithoutTzProp = entityType.FindProperty(
            nameof(TemporalPkHolder.DateTimeWithoutTzKey)
        )!;
        var dateTimeOffsetProp = entityType.FindProperty(
            nameof(TemporalPkHolder.DateTimeOffsetKey)
        )!;
        var timeOnlyProp = entityType.FindProperty(nameof(TemporalPkHolder.TimeOnlyKey))!;
        var timeSpanProp = entityType.FindProperty(nameof(TemporalPkHolder.TimeSpanKey))!;
        var convertedDateKeyProp = entityType.FindProperty(
            nameof(TemporalPkHolder.ConvertedDateKey)
        )!;

        var offsetInstant = new DateTimeOffset(2026, 4, 15, 14, 30, 0, TimeSpan.FromHours(2));
        var utcDateTime = new DateTime(2026, 4, 15, 12, 30, 0, DateTimeKind.Utc);
        var dateOnly = new DateOnly(2026, 4, 15);
        var timeOnly = new TimeOnly(9, 15, 30);
        var timeSpan = new TimeSpan(9, 15, 30);

        RetentionStepBatchExecutor
            .ConvertPkValue(dateOnlyProp, offsetInstant)
            .Should()
            .Be(new DateOnly(2026, 4, 15));
        RetentionStepBatchExecutor
            .ConvertPkValue(dateOnlyProp, utcDateTime)
            .Should()
            .Be(new DateOnly(2026, 4, 15));

        var coercedUtcDt = (DateTime)
            RetentionStepBatchExecutor.ConvertPkValue(dateTimeUtcProp, offsetInstant);
        coercedUtcDt.Should().Be(utcDateTime);
        coercedUtcDt.Kind.Should().Be(DateTimeKind.Utc);

        var coercedWithoutTzDt = (DateTime)
            RetentionStepBatchExecutor.ConvertPkValue(dateTimeWithoutTzProp, offsetInstant);
        coercedWithoutTzDt.Should().Be(new DateTime(2026, 4, 15, 12, 30, 0));
        coercedWithoutTzDt.Kind.Should().Be(DateTimeKind.Unspecified);

        RetentionStepBatchExecutor
            .ConvertPkValue(dateTimeWithoutTzProp, dateOnly)
            .Should()
            .Be(new DateTime(2026, 4, 15, 0, 0, 0, DateTimeKind.Unspecified));

        RetentionStepBatchExecutor
            .ConvertPkValue(dateTimeOffsetProp, utcDateTime)
            .Should()
            .Be(new DateTimeOffset(2026, 4, 15, 12, 30, 0, TimeSpan.Zero));

        RetentionStepBatchExecutor.ConvertPkValue(timeOnlyProp, timeSpan).Should().Be(timeOnly);
        RetentionStepBatchExecutor.ConvertPkValue(timeSpanProp, timeOnly).Should().Be(timeSpan);

        // ValueConverter branch: DateKey wraps DateOnly, raw value arrives as DateTime.
        RetentionStepBatchExecutor
            .ConvertPkValue(convertedDateKeyProp, utcDateTime)
            .Should()
            .Be(new DateKey(dateOnly));
    }

    [Fact]
    public async Task ExecuteStepsAsync_SupportsRawNpgsqlTransaction_OnCommitRollbackAndException()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await context.Database.EnsureCreatedAsync();

        var key1 = new TypedItemId(Guid.Parse("00000000-0000-0000-0000-000000000101"));
        context.SinglePkItems.Add(
            new SinglePkItem
            {
                Id = key1,
                Label = "raw-tx-item",
                IsHidden = false,
            }
        );
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var trace = new List<string>();
        var executor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<SinglePkItem, RecordingOutboxStep>(
                new RecordingOutboxStep(context, "raw-step", trace)
            ),
        ]);
        var stepContext = new RetirementStepContext(
            Guid.NewGuid(),
            "items",
            RetentionStrategy.SoftDelete,
            null,
            new DateTimeOffset(2026, 4, 15, 12, 0, 0, TimeSpan.Zero)
        );

        var connection = (NpgsqlConnection)context.Database.GetDbConnection();
        await connection.OpenAsync();

        // Commit path: raw NpgsqlTransaction opened directly on connection (no UseTransaction).
        await using (var rawTx = await connection.BeginTransactionAsync())
        {
            context.Database.CurrentTransaction.Should().BeNull();
            context
                .Database.AutoTransactionBehavior.Should()
                .Be(AutoTransactionBehavior.WhenNeeded);

            await using (var lease = await CohortConnectionLease.AcquireAsync(context))
            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromSeconds(5)
                )
            )
            {
                uow.HasCallerTransaction.Should().BeTrue();
                uow.Transaction.Should().BeNull();

                var loaded = await executor.LoadEntitiesKeyedAsync(
                    context,
                    uow,
                    typeof(SinglePkItem),
                    [("k1", [key1.Value])]
                );
                loaded.Should().ContainSingle();

                await executor.ExecuteStepsAsync(
                    context,
                    uow,
                    typeof(SinglePkItem),
                    loaded.Select(x => x.Entity).ToArray(),
                    stepContext
                );

                context
                    .Database.AutoTransactionBehavior.Should()
                    .Be(AutoTransactionBehavior.WhenNeeded);
                context.Database.CurrentTransaction.Should().BeNull();
                (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(0);

                await uow.CommitAsync();
            }

            (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(0);
            await rawTx.CommitAsync();
        }

        trace.Should().Equal("raw-step:raw-tx-item");
        (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(1);

        // Savepoint rollback path: uow rolls back its savepoint while rawTx commits cleanly.
        await using (var rawTx = await connection.BeginTransactionAsync())
        {
            await using (var lease = await CohortConnectionLease.AcquireAsync(context))
            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromSeconds(5)
                )
            )
            {
                var loaded = await executor.LoadEntitiesKeyedAsync(
                    context,
                    uow,
                    typeof(SinglePkItem),
                    [("k1", [key1.Value])]
                );

                await executor.ExecuteStepsAsync(
                    context,
                    uow,
                    typeof(SinglePkItem),
                    loaded.Select(x => x.Entity).ToArray(),
                    stepContext
                );

                await uow.RollbackAsync();
            }

            await rawTx.CommitAsync();
        }

        (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(1);

        // Outer rawTx rollback path: uow commits savepoint, caller rolls back rawTx.
        await using (var rawTx = await connection.BeginTransactionAsync())
        {
            await using (var lease = await CohortConnectionLease.AcquireAsync(context))
            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromSeconds(5)
                )
            )
            {
                var loaded = await executor.LoadEntitiesKeyedAsync(
                    context,
                    uow,
                    typeof(SinglePkItem),
                    [("k1", [key1.Value])]
                );

                await executor.ExecuteStepsAsync(
                    context,
                    uow,
                    typeof(SinglePkItem),
                    loaded.Select(x => x.Entity).ToArray(),
                    stepContext
                );

                await uow.CommitAsync();
            }

            await rawTx.RollbackAsync();
        }

        (await CountOutboxRowsAsync(db.MigratorConnectionString)).Should().Be(1);

        // Exception path: AutoTransactionBehavior is restored in finally when a step throws.
        var failingExecutor = new RetentionStepBatchExecutor([
            new TypedRetentionStepExecutor<SinglePkItem, FailingStep>(new FailingStep()),
        ]);
        await using (var rawTx = await connection.BeginTransactionAsync())
        {
            await using (var lease = await CohortConnectionLease.AcquireAsync(context))
            await using (
                var uow = await PostgresUnitOfWork.BeginAsync(
                    context,
                    lease,
                    TimeSpan.FromSeconds(5)
                )
            )
            {
                var loaded = await failingExecutor.LoadEntitiesKeyedAsync(
                    context,
                    uow,
                    typeof(SinglePkItem),
                    [("k1", [key1.Value])]
                );

                var act = () =>
                    failingExecutor.ExecuteStepsAsync(
                        context,
                        uow,
                        typeof(SinglePkItem),
                        loaded.Select(x => x.Entity).ToArray(),
                        stepContext
                    );
                await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("step boom");
                context
                    .Database.AutoTransactionBehavior.Should()
                    .Be(AutoTransactionBehavior.WhenNeeded);
                await uow.RollbackAsync();
            }

            await rawTx.RollbackAsync();
        }
    }

    [Fact]
    public async Task LoadEntitiesKeyedAsync_PairsRecordKeysInPkOrder_ForSingleCompositeAndShadowPks()
    {
        await using var db = await postgres.CreateDatabaseAsync();
        await using var context = CreateDbContext(db.MigratorConnectionString);
        await context.Database.EnsureCreatedAsync();

        var key1 = new TypedItemId(Guid.Parse("00000000-0000-0000-0000-000000000201"));
        var key2 = new TypedItemId(Guid.Parse("00000000-0000-0000-0000-000000000202"));

        context.SinglePkItems.AddRange(
            new SinglePkItem
            {
                Id = key2,
                Label = "second",
                IsHidden = false,
            },
            new SinglePkItem
            {
                Id = key1,
                Label = "first",
                IsHidden = false,
            }
        );

        context.CompositePkItems.AddRange(
            new CompositePkItem
            {
                Partition = new PartitionCode("B"),
                Sequence = 2,
                Note = "B-2",
            },
            new CompositePkItem
            {
                Partition = new PartitionCode("A"),
                Sequence = 1,
                Note = "A-1",
            },
            new CompositePkItem
            {
                Partition = new PartitionCode("A"),
                Sequence = 2,
                Note = "A-2-cross",
            },
            new CompositePkItem
            {
                Partition = new PartitionCode("B"),
                Sequence = 1,
                Note = "B-1-cross",
            }
        );

        AddShadowItem(context, "A", 1, "shadow-A-1");
        AddShadowItem(context, "A", 2, "shadow-A-2-cross");
        AddShadowItem(context, "B", 1, "shadow-B-1-cross");
        AddShadowItem(context, "B", 2, "shadow-B-2");

        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var executor = new RetentionStepBatchExecutor([]);
        await using var lease = await CohortConnectionLease.AcquireAsync(context);
        await using var uow = await PostgresUnitOfWork.BeginAsync(
            context,
            lease,
            TimeSpan.FromSeconds(5)
        );

        // Empty input fast-returns empty.
        var empty = await executor.LoadEntitiesKeyedAsync(context, uow, typeof(SinglePkItem), []);
        empty.Should().BeEmpty();

        // Single PK: input order reversed, output must be PK-ordered with matching RecordKey.
        var loadedSingle = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(SinglePkItem),
            [("rk-2", [key2.Value]), ("rk-1", [key1.Value])]
        );
        loadedSingle
            .Select(x => (x.RecordKey, ((SinglePkItem)x.Entity).Label))
            .Should()
            .Equal(("rk-1", "first"), ("rk-2", "second"));

        // Composite PK: exact RecordKey pairing in PK order, cross-product excluded.
        var loadedComposite = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(CompositePkItem),
            [("rk-B-2", ["B", 2]), ("rk-A-1", ["A", 1])]
        );
        loadedComposite
            .Select(x => (x.RecordKey, ((CompositePkItem)x.Entity).Note))
            .Should()
            .Equal(("rk-A-1", "A-1"), ("rk-B-2", "B-2"));

        // Shadow composite PK: exact RecordKey pairing in PK order, cross-product excluded.
        var loadedShadow = await executor.LoadEntitiesKeyedAsync(
            context,
            uow,
            typeof(ShadowPkItem),
            [("rk-shadow-B-2", ["B", 2]), ("rk-shadow-A-1", ["A", 1])]
        );
        loadedShadow
            .Select(x => (x.RecordKey, ((ShadowPkItem)x.Entity).Payload))
            .Should()
            .Equal(("rk-shadow-A-1", "shadow-A-1"), ("rk-shadow-B-2", "shadow-B-2"));

        context.ChangeTracker.Entries().Should().BeEmpty();
        await uow.CommitAsync();
    }

    private static void AddShadowItem(
        StepExecutorTestDbContext context,
        string tenant,
        int seq,
        string payload
    )
    {
        var item = new ShadowPkItem { Payload = payload };
        var entry = context.Entry(item);
        entry.Property("ShadowTenant").CurrentValue = tenant;
        entry.Property("ShadowSeq").CurrentValue = seq;
        entry.State = EntityState.Added;
    }

    private static StepExecutorTestDbContext CreateDbContext(string connectionString)
    {
        var options = new DbContextOptionsBuilder<StepExecutorTestDbContext>()
            .UseNpgsql(connectionString)
            .Options;
        return new StepExecutorTestDbContext(options);
    }

    private static async Task<int> CountOutboxRowsAsync(string connectionString)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT COUNT(*) FROM step_outbox;", conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    private sealed record FactoryDependency(string Prefix);

    private sealed class RegisteredFactory : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode => AnonymiseFactoryExecutionMode.Static;

        public object? Create(AnonymiseValueContext context) => "registered";
    }

    private sealed class UnregisteredFactory(FactoryDependency dependency) : IAnonymiseValueFactory
    {
        public AnonymiseFactoryExecutionMode ExecutionMode =>
            AnonymiseFactoryExecutionMode.PerRowWithOriginalValue;

        public object? Create(AnonymiseValueContext context) =>
            $"{dependency.Prefix}:{context.OriginalValue}";
    }

    private sealed class RecordingOutboxStep(
        StepExecutorTestDbContext dbContext,
        string stepName,
        List<string> trace
    ) : IRetentionStep<SinglePkItem>
    {
        public async Task ExecuteAsync(
            SinglePkItem row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        )
        {
            trace.Add($"{stepName}:{row.Label}");
            dbContext.Outbox.Add(
                new StepOutboxRow { Id = Guid.NewGuid(), Message = $"{stepName}:{row.Label}" }
            );
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    private sealed class FailingStep : IRetentionStep<SinglePkItem>
    {
        public Task ExecuteAsync(
            SinglePkItem row,
            RetirementStepContext context,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("step boom");
    }

    private readonly record struct TypedItemId(Guid Value);

    private readonly record struct PartitionCode(string Value);

    private readonly record struct DateKey(DateOnly Value);

    private enum ReversedOrderKind
    {
        Beta = 1,
        Alpha = 2,
    }

    private enum UnconvertedIntKind
    {
        First = 1,
        Second = 2,
    }

    private enum UnconvertedByteKind : byte
    {
        Low = 1,
        High = 2,
    }

    private sealed class EnumCompositePkItem
    {
        public UnconvertedIntKind Kind { get; set; }

        public UnconvertedByteKind SubKind { get; set; }

        public int Sequence { get; set; }

        public string Note { get; set; } = string.Empty;
    }

    private sealed class UshortConvertedCompositePkItem
    {
        public UnconvertedIntKind Kind { get; set; }

        public int Sequence { get; set; }

        public string Note { get; set; } = string.Empty;
    }

    // Deliberately non-IComparable and without a ToString() override to prove C# fallback is
    // never used.
    private sealed class OpaquePartitionKey(string value) : IEquatable<OpaquePartitionKey>
    {
        public string Value { get; } = value;

        public bool Equals(OpaquePartitionKey? other) =>
            other is not null && string.Equals(Value, other.Value, StringComparison.Ordinal);

        public override bool Equals(object? obj) =>
            obj is OpaquePartitionKey other && Equals(other);

        public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value);
    }

    private sealed class CollatedCompositePkItem
    {
        public OpaquePartitionKey Partition { get; set; } = new(string.Empty);

        public ReversedOrderKind Kind { get; set; }

        public int Sequence { get; set; }

        public string Note { get; set; } = string.Empty;
    }

    private sealed class SinglePkItem
    {
        public TypedItemId Id { get; set; }

        public string Label { get; set; } = string.Empty;

        public bool IsHidden { get; set; }
    }

    private sealed class CompositePkItem
    {
        public PartitionCode Partition { get; set; }

        public int Sequence { get; set; }

        public string Note { get; set; } = string.Empty;
    }

    private sealed class ShadowPkItem
    {
        public string Payload { get; set; } = string.Empty;
    }

    private sealed class TemporalPkHolder
    {
        public DateOnly DateOnlyKey { get; set; }

        public DateTime DateTimeUtcKey { get; set; }

        public DateTime DateTimeWithoutTzKey { get; set; }

        public DateTimeOffset DateTimeOffsetKey { get; set; }

        public TimeOnly TimeOnlyKey { get; set; }

        public TimeSpan TimeSpanKey { get; set; }

        public DateKey ConvertedDateKey { get; set; }
    }

    private abstract class TpcBase
    {
        public int Id { get; set; }
    }

    private sealed class TpcAlpha : TpcBase
    {
        public string AlphaPayload { get; set; } = string.Empty;
    }

    private sealed class TpcBeta : TpcBase
    {
        public string BetaPayload { get; set; } = string.Empty;
    }

    private sealed class StepOutboxRow
    {
        public Guid Id { get; set; }

        public string Message { get; set; } = string.Empty;
    }

    private sealed class StepExecutorTestDbContext(
        DbContextOptions<StepExecutorTestDbContext> options
    ) : DbContext(options)
    {
        public DbSet<SinglePkItem> SinglePkItems => Set<SinglePkItem>();

        public DbSet<CompositePkItem> CompositePkItems => Set<CompositePkItem>();

        public DbSet<CollatedCompositePkItem> CollatedCompositePkItems =>
            Set<CollatedCompositePkItem>();

        public DbSet<EnumCompositePkItem> EnumCompositePkItems => Set<EnumCompositePkItem>();

        public DbSet<UshortConvertedCompositePkItem> UshortConvertedCompositePkItems =>
            Set<UshortConvertedCompositePkItem>();

        public DbSet<ShadowPkItem> ShadowPkItems => Set<ShadowPkItem>();

        public DbSet<TpcAlpha> TpcAlphas => Set<TpcAlpha>();

        public DbSet<TpcBeta> TpcBetas => Set<TpcBeta>();

        public DbSet<StepOutboxRow> Outbox => Set<StepOutboxRow>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<SinglePkItem>(b =>
            {
                b.ToTable("single_pk_items");
                b.HasKey(x => x.Id);
                b.Property(x => x.Id)
                    .HasColumnName("custom_item_id")
                    .HasConversion(v => v.Value, v => new TypedItemId(v));
                b.Property(x => x.Label).HasColumnName("item_label");
                b.Property(x => x.IsHidden).HasColumnName("is_hidden");
                b.HasQueryFilter(x => !x.IsHidden);
            });

            modelBuilder.Entity<CompositePkItem>(b =>
            {
                b.ToTable("composite_pk_items");
                b.HasKey(x => new { x.Partition, x.Sequence });
                b.Property(x => x.Partition)
                    .HasColumnName("part_code")
                    .HasConversion(v => v.Value, v => new PartitionCode(v));
                b.Property(x => x.Sequence).HasColumnName("seq_num");
                b.Property(x => x.Note).HasColumnName("note_text");
            });

            modelBuilder.Entity<CollatedCompositePkItem>(b =>
            {
                b.ToTable("collated_composite_pk_items");
                b.HasKey(x => new
                {
                    x.Partition,
                    x.Kind,
                    x.Sequence,
                });
                b.Property(x => x.Partition)
                    .HasColumnName("part_key")
                    .UseCollation("und-x-icu")
                    .HasConversion(v => v.Value, v => new OpaquePartitionKey(v));
                b.Property(x => x.Kind)
                    .HasColumnName("kind_name")
                    .HasConversion(v => v.ToString(), v => Enum.Parse<ReversedOrderKind>(v));
                b.Property(x => x.Sequence).HasColumnName("seq_num");
                b.Property(x => x.Note).HasColumnName("note_text");
            });

            modelBuilder.Entity<EnumCompositePkItem>(b =>
            {
                b.ToTable("enum_composite_pk_items");
                b.HasKey(x => new
                {
                    x.Kind,
                    x.SubKind,
                    x.Sequence,
                });
                b.Property(x => x.Kind).HasColumnName("kind_code");
                b.Property(x => x.SubKind).HasColumnName("sub_kind_code");
                b.Property(x => x.Sequence).HasColumnName("seq_num");
                b.Property(x => x.Note).HasColumnName("note_text");
            });

            modelBuilder.Entity<UshortConvertedCompositePkItem>(b =>
            {
                b.ToTable("ushort_converted_composite_pk_items");
                b.HasKey(x => new { x.Kind, x.Sequence });
                b.Property(x => x.Kind)
                    .HasColumnName("kind_ushort")
                    .HasConversion(v => (ushort)v, v => (UnconvertedIntKind)v);
                b.Property(x => x.Sequence).HasColumnName("seq_num");
                b.Property(x => x.Note).HasColumnName("note_text");
            });

            modelBuilder.Entity<ShadowPkItem>(b =>
            {
                b.ToTable("shadow_pk_items");
                b.Property<string>("ShadowTenant").HasColumnName("shadow_tenant");
                b.Property<int>("ShadowSeq").HasColumnName("shadow_seq");
                b.HasKey("ShadowTenant", "ShadowSeq");
                b.Property(x => x.Payload).HasColumnName("payload");
            });

            modelBuilder.Entity<TemporalPkHolder>(b =>
            {
                b.ToTable("temporal_pk_holders");
                b.HasKey(x => x.DateOnlyKey);
                b.Property(x => x.DateTimeUtcKey).HasColumnType("timestamp with time zone");
                b.Property(x => x.DateTimeWithoutTzKey)
                    .HasColumnType("timestamp without time zone");
                b.Property(x => x.ConvertedDateKey)
                    .HasConversion(v => v.Value, v => new DateKey(v));
            });

            modelBuilder.Entity<TpcBase>().UseTpcMappingStrategy();
            modelBuilder.Entity<TpcAlpha>(b =>
            {
                b.ToTable("tpc_alpha_items");
                b.Property(x => x.Id).ValueGeneratedNever();
            });
            modelBuilder.Entity<TpcBeta>(b =>
            {
                b.ToTable("tpc_beta_items");
                b.Property(x => x.Id).ValueGeneratedNever();
            });

            modelBuilder.Entity<StepOutboxRow>(b =>
            {
                b.ToTable("step_outbox");
                b.HasKey(x => x.Id);
                b.Property(x => x.Message).HasColumnName("message");
            });
        }
    }
}
