using System.Globalization;
using Cohort.Application;
using Cohort.Domain;
using Cohort.Hosting;
using Cohort.Tests.Support.Judge;
using Cohort.Tests.Support.Postgres;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Cohort.Tests.LayerB.Corpus;

public sealed class EShopOrderingSuite : ILayerBSuite
{
    private const string SchemaName = "ordering";

    private const string BuyerEntityIdText = "b4010000-0000-0000-0000-000000000001";
    private const string PaymentMethodEntityIdText = "b4010000-0000-0000-0000-000000000002";
    private const string OrderEntityIdText = "b4010000-0000-0000-0000-000000000003";

    private static readonly DateTimeOffset _sweepAt = new(2026, 6, 30, 0, 0, 0, TimeSpan.Zero);

    private const string TemplateSchemaSql = """
        CREATE SCHEMA ordering;

        CREATE SEQUENCE ordering.buyerseq START WITH 1 INCREMENT BY 10 NO CYCLE;
        CREATE SEQUENCE ordering.orderseq START WITH 1 INCREMENT BY 10 NO CYCLE;
        CREATE SEQUENCE ordering.orderitemseq START WITH 1 INCREMENT BY 10 NO CYCLE;
        CREATE SEQUENCE ordering.paymentseq START WITH 1 INCREMENT BY 10 NO CYCLE;

        CREATE TABLE ordering.cardtypes (
            "Id" integer NOT NULL,
            "Name" character varying(200) NOT NULL,
            CONSTRAINT "PK_cardtypes" PRIMARY KEY ("Id")
        );

        CREATE TABLE ordering.buyers (
            "Id" integer NOT NULL,
            "IdentityGuid" character varying(200) NOT NULL,
            "Name" text NULL,
            "CreatedAt" timestamp with time zone NOT NULL,
            CONSTRAINT "PK_buyers" PRIMARY KEY ("Id")
        );

        CREATE UNIQUE INDEX "IX_buyers_IdentityGuid" ON ordering.buyers ("IdentityGuid");

        CREATE TABLE ordering.paymentmethods (
            "Id" integer NOT NULL,
            "CardTypeId" integer NOT NULL,
            "BuyerId" integer NOT NULL,
            "Alias" character varying(200) NOT NULL,
            "CardHolderName" character varying(200) NOT NULL,
            "CardNumber" character varying(25) NOT NULL,
            "Expiration" timestamp with time zone NOT NULL,
            CONSTRAINT "PK_paymentmethods" PRIMARY KEY ("Id"),
            CONSTRAINT "FK_paymentmethods_buyers_BuyerId"
                FOREIGN KEY ("BuyerId") REFERENCES ordering.buyers ("Id") ON DELETE CASCADE,
            CONSTRAINT "FK_paymentmethods_cardtypes_CardTypeId"
                FOREIGN KEY ("CardTypeId") REFERENCES ordering.cardtypes ("Id") ON DELETE CASCADE
        );

        CREATE INDEX "IX_paymentmethods_BuyerId" ON ordering.paymentmethods ("BuyerId");
        CREATE INDEX "IX_paymentmethods_CardTypeId" ON ordering.paymentmethods ("CardTypeId");

        CREATE TABLE ordering.orders (
            "Id" integer NOT NULL,
            "OrderDate" timestamp with time zone NOT NULL,
            "Address_Street" text NULL,
            "Address_City" text NULL,
            "Address_State" text NULL,
            "Address_Country" text NULL,
            "Address_ZipCode" text NULL,
            "BuyerId" integer NULL,
            "BuyerIdentityGuid" character varying(200) NULL,
            "OrderStatus" character varying(30) NOT NULL,
            "Description" text NULL,
            "PaymentMethodId" integer NULL,
            CONSTRAINT "PK_orders" PRIMARY KEY ("Id"),
            CONSTRAINT "FK_orders_buyers_BuyerId"
                FOREIGN KEY ("BuyerId") REFERENCES ordering.buyers ("Id") ON DELETE NO ACTION,
            CONSTRAINT "FK_orders_paymentmethods_PaymentMethodId"
                FOREIGN KEY ("PaymentMethodId") REFERENCES ordering.paymentmethods ("Id") ON DELETE RESTRICT
        );

        CREATE INDEX "IX_orders_BuyerId" ON ordering.orders ("BuyerId");
        CREATE INDEX "IX_orders_PaymentMethodId" ON ordering.orders ("PaymentMethodId");

        CREATE TABLE ordering."orderItems" (
            "Id" integer NOT NULL,
            "ProductName" text NOT NULL,
            "PictureUrl" text NULL,
            "UnitPrice" numeric NOT NULL,
            "Discount" numeric NOT NULL,
            "Units" integer NOT NULL,
            "ProductId" integer NOT NULL,
            "OrderId" integer NOT NULL,
            CONSTRAINT "PK_orderItems" PRIMARY KEY ("Id"),
            CONSTRAINT "FK_orderItems_orders_OrderId"
                FOREIGN KEY ("OrderId") REFERENCES ordering.orders ("Id") ON DELETE CASCADE
        );

        CREATE INDEX "IX_orderItems_OrderId" ON ordering."orderItems" ("OrderId");

        GRANT USAGE ON SCHEMA ordering TO cohort_app_tenant, cohort_app_system;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ordering TO cohort_app_tenant;
        GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ordering TO cohort_app_tenant;
        GRANT SELECT ON ALL TABLES IN SCHEMA ordering TO cohort_app_system;
        GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ordering TO cohort_app_system;

        ALTER DEFAULT PRIVILEGES FOR ROLE cohort_migrator IN SCHEMA ordering
            GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO cohort_app_tenant;
        ALTER DEFAULT PRIVILEGES FOR ROLE cohort_migrator IN SCHEMA ordering
            GRANT USAGE, SELECT ON SEQUENCES TO cohort_app_tenant;
        ALTER DEFAULT PRIVILEGES FOR ROLE cohort_migrator IN SCHEMA ordering
            GRANT SELECT ON TABLES TO cohort_app_system;
        """;

    public string SuiteName => "EShopOrdering";

    public async Task<LayerBSuiteResult> RunAsync(
        PostgresContainerFixture postgres,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var templateName = await postgres
            .CreateTemplateDatabaseAsync(
                async connection =>
                {
                    await using var command = new NpgsqlCommand(TemplateSchemaSql, connection);
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        var cases = new List<LayerBCaseResult>
        {
            await RunNonPublicSchemaSweepWithOwnedAddressAsync(
                    postgres,
                    templateName,
                    cancellationToken
                )
                .ConfigureAwait(false),
            await RunRestrictChildBlocksParentPurgeAsync(postgres, templateName, cancellationToken)
                .ConfigureAwait(false),
            await RunErasureNonPublicTablesAsync(postgres, templateName, cancellationToken)
                .ConfigureAwait(false),
        };

        return new LayerBSuiteResult(SuiteName, cases, []);
    }

    private static async Task<LayerBCaseResult> RunNonPublicSchemaSweepWithOwnedAddressAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        await using var provider = BuildServiceProvider(
            db.TenantRoleConnectionString,
            new Dictionary<string, RetentionRule?>(StringComparer.Ordinal)
            {
                ["eshop-orders"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                ["eshop-buyers"] = new(RetentionPeriod.FromYears(5), RetentionStrategy.Purge),
                ["eshop-payment-methods"] = new(
                    RetentionPeriod.FromYears(5),
                    RetentionStrategy.Purge
                ),
            }
        );

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/eshop-ordering/non-public-schema-sweep-with-owned-address",
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var context = scope.ServiceProvider.GetRequiredService<OrderingDbContext>();

                    var visa = new CardType { Id = 1, Name = "Visa" };
                    var buyer = new Buyer
                    {
                        IdentityGuid = "buyer-001",
                        Name = "Ada Lovelace",
                        CreatedAt = _sweepAt.AddDays(-10),
                    };
                    var paymentMethod = new PaymentMethod
                    {
                        CardType = visa,
                        Buyer = buyer,
                        Alias = "Primary Visa",
                        CardHolderName = "Ada Lovelace",
                        CardNumber = "4111-XXXX-XXXX-1111",
                        Expiration = _sweepAt.AddDays(180),
                    };

                    var dueOrder = new Order
                    {
                        OrderDate = _sweepAt.AddDays(-60),
                        Address = new Address
                        {
                            Street = "12 Analytical Engine Way",
                            City = "London",
                            State = "Greater London",
                            Country = "UK",
                            ZipCode = "SW1A 1AA",
                        },
                        Buyer = buyer,
                        BuyerIdentityGuid = buyer.IdentityGuid,
                        OrderStatus = "Shipped",
                        Description = "Due historical order",
                        PaymentMethod = paymentMethod,
                        OrderItems =
                        [
                            new OrderItem
                            {
                                ProductName = "Brass Gear",
                                UnitPrice = 19.50m,
                                Discount = 0m,
                                Units = 2,
                                ProductId = 101,
                            },
                        ],
                    };

                    var freshOrder = new Order
                    {
                        OrderDate = _sweepAt.AddDays(-5),
                        Address = new Address
                        {
                            Street = "42 Babbage Square",
                            City = "Bristol",
                            State = "Avon",
                            Country = "UK",
                            ZipCode = "BS1 4TR",
                        },
                        Buyer = buyer,
                        BuyerIdentityGuid = buyer.IdentityGuid,
                        OrderStatus = "Submitted",
                        Description = "Active recent order",
                        PaymentMethod = paymentMethod,
                        OrderItems =
                        [
                            new OrderItem
                            {
                                ProductName = "Punch Card Pack",
                                UnitPrice = 9.99m,
                                Discount = 0m,
                                Units = 5,
                                ProductId = 102,
                            },
                        ],
                    };

                    context.CardTypes.Add(visa);
                    context.Buyers.Add(buyer);
                    context.PaymentMethods.Add(paymentMethod);
                    context.Orders.AddRange(dueOrder, freshOrder);
                    await context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

                    return (
                        DueOrderId: dueOrder.Id,
                        DueItemId: dueOrder.OrderItems[0].Id,
                        FreshOrderId: freshOrder.Id,
                        FreshItemId: freshOrder.OrderItems[0].Id
                    );
                },
                async state =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var result = await sweep
                        .ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt), cancellationToken)
                        .ConfigureAwait(false);

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "orders",
                                [
                                    RowExpectation.Purged(IdKey(state.DueOrderId)),
                                    RowExpectation.Present(
                                        IdKey(state.FreshOrderId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["Address_Street"] = "42 Babbage Square",
                                            ["Address_City"] = "Bristol",
                                            ["Address_ZipCode"] = "BS1 4TR",
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.orders post-state"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "orderItems",
                                [
                                    RowExpectation.Purged(IdKey(state.DueItemId)),
                                    RowExpectation.Present(
                                        IdKey(state.FreshItemId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["ProductName"] = "Punch Card Pack",
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.orderItems post-state"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: null,
                                    RunKind: "sweep",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    [
                                        new ExpectedEntitySummary(
                                            BuyerEntityIdText,
                                            "eshop-buyers",
                                            "purge",
                                            Affected: 0,
                                            Held: 0,
                                            Blocked: 0,
                                            Deferred: 0,
                                            NullAnchor: 0
                                        ),
                                        new ExpectedEntitySummary(
                                            PaymentMethodEntityIdText,
                                            "eshop-payment-methods",
                                            "purge",
                                            Affected: 0,
                                            Held: 0,
                                            Blocked: 0,
                                            Deferred: 0,
                                            NullAnchor: 0
                                        ),
                                        new ExpectedEntitySummary(
                                            OrderEntityIdText,
                                            "eshop-orders",
                                            "purge",
                                            Affected: 1,
                                            Held: 0,
                                            Blocked: 0,
                                            Deferred: 0,
                                            NullAnchor: 0,
                                            ExpectedRecordKeys:
                                            [
                                                state.DueOrderId.ToString(
                                                    CultureInfo.InvariantCulture
                                                ),
                                            ]
                                        ),
                                    ]
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering sweep ledger"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static async Task<LayerBCaseResult> RunRestrictChildBlocksParentPurgeAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        await using var provider = BuildServiceProvider(
            db.TenantRoleConnectionString,
            new Dictionary<string, RetentionRule?>(StringComparer.Ordinal)
            {
                ["eshop-orders"] = new(RetentionPeriod.FromDays(30), RetentionStrategy.Purge),
                ["eshop-buyers"] = new(RetentionPeriod.FromYears(5), RetentionStrategy.Purge),
                ["eshop-payment-methods"] = new(
                    RetentionPeriod.FromDays(30),
                    RetentionStrategy.Purge
                ),
            }
        );

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/eshop-ordering/restrict-child-blocks-parent-purge",
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var context = scope.ServiceProvider.GetRequiredService<OrderingDbContext>();

                    var mastercard = new CardType { Id = 2, Name = "Mastercard" };
                    var buyer = new Buyer
                    {
                        IdentityGuid = "buyer-restrict-001",
                        Name = "Grace Hopper",
                        CreatedAt = _sweepAt.AddDays(-10),
                    };
                    var duePaymentMethod = new PaymentMethod
                    {
                        CardType = mastercard,
                        Buyer = buyer,
                        Alias = "Expired Corporate Card",
                        CardHolderName = "Grace Hopper",
                        CardNumber = "5500-XXXX-XXXX-0004",
                        Expiration = _sweepAt.AddDays(-90),
                    };
                    var referencingFreshOrder = new Order
                    {
                        OrderDate = _sweepAt.AddDays(-5),
                        Address = new Address
                        {
                            Street = "1 Compiler Lane",
                            City = "New Haven",
                            State = "CT",
                            Country = "US",
                            ZipCode = "06510",
                        },
                        Buyer = buyer,
                        BuyerIdentityGuid = buyer.IdentityGuid,
                        OrderStatus = "Paid",
                        Description = "Order referencing due payment method via ON DELETE RESTRICT",
                        PaymentMethod = duePaymentMethod,
                    };

                    context.CardTypes.Add(mastercard);
                    context.Buyers.Add(buyer);
                    context.PaymentMethods.Add(duePaymentMethod);
                    context.Orders.Add(referencingFreshOrder);
                    await context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

                    return (
                        PaymentMethodId: duePaymentMethod.Id,
                        OrderId: referencingFreshOrder.Id
                    );
                },
                async state =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var sweep = scope.ServiceProvider.GetRequiredService<IRetentionSweep>();
                    var result = await sweep
                        .ExecuteAsync(RetentionSweepRequest.Untenanted(_sweepAt), cancellationToken)
                        .ConfigureAwait(false);

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "paymentmethods",
                                [
                                    RowExpectation.Present(
                                        IdKey(state.PaymentMethodId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["Alias"] = "Expired Corporate Card",
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.paymentmethods post-state (blocked by RESTRICT)"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "orders",
                                [
                                    RowExpectation.Present(
                                        IdKey(state.OrderId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["PaymentMethodId"] = state.PaymentMethodId,
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.orders post-state"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: null,
                                    RunKind: "sweep",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    [
                                        new ExpectedEntitySummary(
                                            BuyerEntityIdText,
                                            "eshop-buyers",
                                            "purge",
                                            Affected: 0,
                                            Held: 0,
                                            Blocked: 0,
                                            Deferred: 0,
                                            NullAnchor: 0
                                        ),
                                        new ExpectedEntitySummary(
                                            PaymentMethodEntityIdText,
                                            "eshop-payment-methods",
                                            "purge",
                                            Affected: 0,
                                            Held: 0,
                                            Blocked: 1,
                                            Deferred: 0,
                                            NullAnchor: 0
                                        ),
                                        new ExpectedEntitySummary(
                                            OrderEntityIdText,
                                            "eshop-orders",
                                            "purge",
                                            Affected: 0,
                                            Held: 0,
                                            Blocked: 0,
                                            Deferred: 0,
                                            NullAnchor: 0
                                        ),
                                    ]
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering RESTRICT-blocked sweep ledger"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static async Task<LayerBCaseResult> RunErasureNonPublicTablesAsync(
        PostgresContainerFixture postgres,
        string templateName,
        CancellationToken cancellationToken
    )
    {
        await using var db = await postgres
            .CreateDatabaseAsync(templateName, cancellationToken)
            .ConfigureAwait(false);

        await using var provider = BuildServiceProvider(
            db.TenantRoleConnectionString,
            new Dictionary<string, RetentionRule?>(StringComparer.Ordinal)
            {
                ["eshop-orders"] = new(RetentionPeriod.FromYears(5), RetentionStrategy.Purge),
                ["eshop-buyers"] = new(RetentionPeriod.FromYears(5), RetentionStrategy.Purge),
                ["eshop-payment-methods"] = new(
                    RetentionPeriod.FromYears(5),
                    RetentionStrategy.Purge
                ),
            }
        );

        const string targetBuyerGuid = "buyer-erase-target";
        const string bystanderBuyerGuid = "buyer-erase-bystander";

        return await LayerBExecutionHelper
            .RunCaseAsync(
                "corpus/eshop-ordering/erasure-non-public-tables",
                async () =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var context = scope.ServiceProvider.GetRequiredService<OrderingDbContext>();

                    var amex = new CardType { Id = 3, Name = "Amex" };
                    var targetBuyer = new Buyer
                    {
                        IdentityGuid = targetBuyerGuid,
                        Name = "Target Buyer",
                        CreatedAt = _sweepAt.AddDays(-15),
                    };
                    var bystanderBuyer = new Buyer
                    {
                        IdentityGuid = bystanderBuyerGuid,
                        Name = "Bystander Buyer",
                        CreatedAt = _sweepAt.AddDays(-15),
                    };

                    var targetPayment = new PaymentMethod
                    {
                        CardType = amex,
                        Buyer = targetBuyer,
                        Alias = "Target Card",
                        CardHolderName = "Target Buyer",
                        CardNumber = "3782-XXXX-XXXX-0001",
                        Expiration = _sweepAt.AddDays(365),
                    };
                    var bystanderPayment = new PaymentMethod
                    {
                        CardType = amex,
                        Buyer = bystanderBuyer,
                        Alias = "Bystander Card",
                        CardHolderName = "Bystander Buyer",
                        CardNumber = "3782-XXXX-XXXX-0002",
                        Expiration = _sweepAt.AddDays(365),
                    };

                    var targetOrder = new Order
                    {
                        OrderDate = _sweepAt.AddDays(-10),
                        Address = new Address
                        {
                            Street = "10 Erasure Road",
                            City = "Leeds",
                            State = "West Yorkshire",
                            Country = "UK",
                            ZipCode = "LS1 1AA",
                        },
                        Buyer = targetBuyer,
                        BuyerIdentityGuid = targetBuyerGuid,
                        OrderStatus = "Submitted",
                        PaymentMethod = targetPayment,
                        OrderItems =
                        [
                            new OrderItem
                            {
                                ProductName = "Target Widget",
                                UnitPrice = 12.00m,
                                Discount = 0m,
                                Units = 1,
                                ProductId = 201,
                            },
                        ],
                    };
                    var bystanderOrder = new Order
                    {
                        OrderDate = _sweepAt.AddDays(-10),
                        Address = new Address
                        {
                            Street = "20 Keep Avenue",
                            City = "York",
                            State = "North Yorkshire",
                            Country = "UK",
                            ZipCode = "YO1 7EP",
                        },
                        Buyer = bystanderBuyer,
                        BuyerIdentityGuid = bystanderBuyerGuid,
                        OrderStatus = "Submitted",
                        PaymentMethod = bystanderPayment,
                        OrderItems =
                        [
                            new OrderItem
                            {
                                ProductName = "Bystander Widget",
                                UnitPrice = 24.00m,
                                Discount = 0m,
                                Units = 1,
                                ProductId = 202,
                            },
                        ],
                    };

                    context.CardTypes.Add(amex);
                    context.Buyers.AddRange(targetBuyer, bystanderBuyer);
                    context.PaymentMethods.AddRange(targetPayment, bystanderPayment);
                    context.Orders.AddRange(targetOrder, bystanderOrder);
                    await context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

                    return (
                        TargetBuyerId: targetBuyer.Id,
                        BystanderBuyerId: bystanderBuyer.Id,
                        TargetPaymentId: targetPayment.Id,
                        BystanderPaymentId: bystanderPayment.Id,
                        TargetOrderId: targetOrder.Id,
                        BystanderOrderId: bystanderOrder.Id,
                        TargetItemId: targetOrder.OrderItems[0].Id,
                        BystanderItemId: bystanderOrder.OrderItems[0].Id
                    );
                },
                async state =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var erasure = scope.ServiceProvider.GetRequiredService<IRetentionErasure>();
                    var result = await erasure
                        .ExecuteAsync(
                            RetentionErasureRequest.Untenanted(
                                ErasureScope.For("buyer", targetBuyerGuid),
                                _sweepAt
                            ),
                            cancellationToken
                        )
                        .ConfigureAwait(false);

                    if (!result.Complete)
                    {
                        throw new InvalidOperationException(
                            "Expected non-public schema erasure run to complete cleanly."
                        );
                    }

                    var tableJudge = new TablePostStateJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "orders",
                                [
                                    RowExpectation.Purged(IdKey(state.TargetOrderId)),
                                    RowExpectation.Present(
                                        IdKey(state.BystanderOrderId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["BuyerIdentityGuid"] = bystanderBuyerGuid,
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.orders post-erasure"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "orderItems",
                                [
                                    RowExpectation.Purged(IdKey(state.TargetItemId)),
                                    RowExpectation.Present(
                                        IdKey(state.BystanderItemId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["ProductName"] = "Bystander Widget",
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.orderItems post-erasure"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "buyers",
                                [
                                    RowExpectation.Purged(IdKey(state.TargetBuyerId)),
                                    RowExpectation.Present(
                                        IdKey(state.BystanderBuyerId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["IdentityGuid"] = bystanderBuyerGuid,
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.buyers post-erasure"
                    );

                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await tableJudge
                            .VerifyAsync(
                                SchemaName,
                                "paymentmethods",
                                [
                                    RowExpectation.Purged(IdKey(state.TargetPaymentId)),
                                    RowExpectation.Present(
                                        IdKey(state.BystanderPaymentId),
                                        new Dictionary<string, object?>(StringComparer.Ordinal)
                                        {
                                            ["Alias"] = "Bystander Card",
                                        }
                                    ),
                                ],
                                strictRowCount: true,
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering.paymentmethods post-erasure"
                    );

                    var ledgerJudge = new LedgerJudge(db.AdminConnectionString);
                    LayerBExecutionHelper.EnsureJudgeMatch(
                        await ledgerJudge
                            .VerifyRunAsync(
                                SchemaName,
                                new ExpectedRetentionRun(
                                    result.SweepId,
                                    TenantId: null,
                                    RunKind: "erasure",
                                    Status: "completed",
                                    RequireCompletedAt: true,
                                    [
                                        new ExpectedEntitySummary(
                                            OrderEntityIdText,
                                            "eshop-orders",
                                            "purge",
                                            Affected: 1,
                                            Held: 0,
                                            Blocked: 0,
                                            Deferred: 0,
                                            NullAnchor: 0
                                        ),
                                        new ExpectedEntitySummary(
                                            BuyerEntityIdText,
                                            "eshop-buyers",
                                            "purge",
                                            Affected: 1,
                                            Held: 0,
                                            Blocked: 0,
                                            Deferred: 0,
                                            NullAnchor: 0
                                        ),
                                    ]
                                ),
                                cancellationToken
                            )
                            .ConfigureAwait(false),
                        "ordering erasure ledger"
                    );
                }
            )
            .ConfigureAwait(false);
    }

    private static ServiceProvider BuildServiceProvider(
        string connectionString,
        IReadOnlyDictionary<string, RetentionRule?> rules
    )
    {
        var services = new ServiceCollection();
        services.AddDbContext<OrderingDbContext>(options => options.UseNpgsql(connectionString));
        services.AddSingleton<IRetentionRuleProvider>(new StaticRuleProvider(rules));
        services.AddCohort<OrderingDbContext>(options => options.SingleTenant());
        return services.BuildServiceProvider();
    }

    private static Dictionary<string, object?> IdKey(int id) =>
        new(StringComparer.Ordinal) { ["Id"] = id };

    private sealed class StaticRuleProvider(IReadOnlyDictionary<string, RetentionRule?> rules)
        : IRetentionRuleProvider
    {
        public Task<RetentionRule?> ResolveAsync(
            RetentionResolutionContext context,
            CancellationToken cancellationToken = default
        ) => Task.FromResult(rules.GetValueOrDefault(context.Category));
    }

    private sealed class OrderingDbContext(DbContextOptions<OrderingDbContext> options)
        : DbContext(options)
    {
        public DbSet<CardType> CardTypes => Set<CardType>();

        public DbSet<Buyer> Buyers => Set<Buyer>();

        public DbSet<PaymentMethod> PaymentMethods => Set<PaymentMethod>();

        public DbSet<Order> Orders => Set<Order>();

        public DbSet<OrderItem> OrderItems => Set<OrderItem>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.HasDefaultSchema(SchemaName);

            modelBuilder.HasSequence<long>("buyerseq", SchemaName).StartsAt(1).IncrementsBy(10);
            modelBuilder.HasSequence<long>("orderseq", SchemaName).StartsAt(1).IncrementsBy(10);
            modelBuilder.HasSequence<long>("orderitemseq", SchemaName).StartsAt(1).IncrementsBy(10);
            modelBuilder.HasSequence<long>("paymentseq", SchemaName).StartsAt(1).IncrementsBy(10);

            modelBuilder.Entity<CardType>(entity =>
            {
                entity.ToTable("cardtypes");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).ValueGeneratedNever();
                entity.Property(e => e.Name).HasMaxLength(200).IsRequired();
            });

            modelBuilder.Entity<Buyer>(entity =>
            {
                entity.ToTable("buyers");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).UseHiLo("buyerseq", SchemaName);
                entity.Property(e => e.IdentityGuid).HasMaxLength(200).IsRequired();
                entity.HasIndex(e => e.IdentityGuid).IsUnique();
                entity.Property(e => e.CreatedAt).IsRequired();
            });

            modelBuilder.Entity<PaymentMethod>(entity =>
            {
                entity.ToTable("paymentmethods");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).UseHiLo("paymentseq", SchemaName);
                entity.Property(e => e.Alias).HasMaxLength(200).IsRequired();
                entity.Property(e => e.CardHolderName).HasMaxLength(200).IsRequired();
                entity.Property(e => e.CardNumber).HasMaxLength(25).IsRequired();
                entity.Property(e => e.Expiration).IsRequired();

                entity
                    .HasOne(e => e.Buyer)
                    .WithMany(b => b.PaymentMethods)
                    .HasForeignKey(e => e.BuyerId)
                    .OnDelete(DeleteBehavior.Cascade);

                entity
                    .HasOne(e => e.CardType)
                    .WithMany()
                    .HasForeignKey(e => e.CardTypeId)
                    .OnDelete(DeleteBehavior.Cascade);
            });

            modelBuilder.Entity<Order>(entity =>
            {
                entity.ToTable("orders");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).UseHiLo("orderseq", SchemaName);
                entity.Property(e => e.OrderDate).IsRequired();
                entity.Property(e => e.OrderStatus).HasMaxLength(30).IsRequired();
                entity.Property(e => e.BuyerIdentityGuid).HasMaxLength(200);

                entity.OwnsOne(
                    e => e.Address,
                    address =>
                    {
                        address.Property(a => a.Street).HasColumnName("Address_Street");
                        address.Property(a => a.City).HasColumnName("Address_City");
                        address.Property(a => a.State).HasColumnName("Address_State");
                        address.Property(a => a.Country).HasColumnName("Address_Country");
                        address.Property(a => a.ZipCode).HasColumnName("Address_ZipCode");
                    }
                );

                entity
                    .HasOne(e => e.Buyer)
                    .WithMany()
                    .HasForeignKey(e => e.BuyerId)
                    .OnDelete(DeleteBehavior.ClientSetNull);

                entity
                    .HasOne(e => e.PaymentMethod)
                    .WithMany()
                    .HasForeignKey(e => e.PaymentMethodId)
                    .OnDelete(DeleteBehavior.Restrict);
            });

            modelBuilder.Entity<OrderItem>(entity =>
            {
                entity.ToTable("orderItems");
                entity.HasKey(e => e.Id);
                entity.Property(e => e.Id).UseHiLo("orderitemseq", SchemaName);
                entity.Property(e => e.ProductName).IsRequired();

                entity
                    .HasOne(e => e.Order)
                    .WithMany(o => o.OrderItems)
                    .HasForeignKey(e => e.OrderId)
                    .OnDelete(DeleteBehavior.Cascade);
            });
        }
    }

    [ExemptFromRetention("Static payment card reference table")]
    private sealed class CardType
    {
        public int Id { get; set; }

        public string Name { get; set; } = string.Empty;
    }

    [Retain("eshop-buyers", nameof(CreatedAt))]
    [RetentionEntityId(BuyerEntityIdText)]
    private sealed class Buyer
    {
        public int Id { get; set; }

        [ErasureSubject("buyer")]
        public string IdentityGuid { get; set; } = string.Empty;

        public string? Name { get; set; }

        public DateTimeOffset CreatedAt { get; set; }

        public List<PaymentMethod> PaymentMethods { get; } = [];
    }

    [Retain("eshop-payment-methods", nameof(Expiration))]
    [RetentionEntityId(PaymentMethodEntityIdText)]
    private sealed class PaymentMethod
    {
        public int Id { get; set; }

        public int CardTypeId { get; set; }

        public CardType CardType { get; set; } = null!;

        public int BuyerId { get; set; }

        public Buyer Buyer { get; set; } = null!;

        public string Alias { get; set; } = string.Empty;

        public string CardHolderName { get; set; } = string.Empty;

        public string CardNumber { get; set; } = string.Empty;

        public DateTimeOffset Expiration { get; set; }
    }

    [Retain("eshop-orders", nameof(OrderDate))]
    [RetentionEntityId(OrderEntityIdText)]
    private sealed class Order
    {
        public int Id { get; set; }

        public DateTimeOffset OrderDate { get; set; }

        public Address Address { get; set; } = new();

        public int? BuyerId { get; set; }

        public Buyer? Buyer { get; set; }

        [ErasureSubject("buyer")]
        public string? BuyerIdentityGuid { get; set; }

        public string OrderStatus { get; set; } = string.Empty;

        public string? Description { get; set; }

        public int? PaymentMethodId { get; set; }

        public PaymentMethod? PaymentMethod { get; set; }

        public List<OrderItem> OrderItems { get; set; } = [];
    }

    private sealed class Address
    {
        public string? Street { get; set; }

        public string? City { get; set; }

        public string? State { get; set; }

        public string? Country { get; set; }

        public string? ZipCode { get; set; }
    }

    [ExemptFromRetention("Order line items cascade-deleted with parent order")]
    private sealed class OrderItem
    {
        public int Id { get; set; }

        public string ProductName { get; set; } = string.Empty;

        public string? PictureUrl { get; set; }

        public decimal UnitPrice { get; set; }

        public decimal Discount { get; set; }

        public int Units { get; set; }

        public int ProductId { get; set; }

        public int OrderId { get; set; }

        public Order Order { get; set; } = null!;
    }
}
