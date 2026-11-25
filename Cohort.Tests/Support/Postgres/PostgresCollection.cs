using System.Diagnostics.CodeAnalysis;
using Xunit;

namespace Cohort.Tests.Support.Postgres;

[CollectionDefinition(Name)]
[SuppressMessage(
    "Naming",
    "CA1711:Identifiers should not have incorrect suffix",
    Justification = "xUnit [CollectionDefinition] marker follows xUnit collection naming convention."
)]
public sealed class PostgresCollection : ICollectionFixture<PostgresContainerFixture>
{
    public const string Name = "Postgres";
}
