using System;
using DtPipe.Adapters.DuckDB;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.DuckDB;

/// <summary>
/// The parser no longer sees connection-string prefixes: ComponentSelector splits
/// "duck+mysql:Host=…" into variant "mysql" and details "Host=…" before any adapter is reached.
/// These tests therefore drive it the way the runtime does — (variant, details) — and the
/// selector grammar itself is covered by ComponentSelectorTests.
/// <para>
/// A variant is always refused: ATTACH gives a catalog but neither COPY, bulk load nor upsert, so
/// no database is routed that way. The refusal carries an actionable message, and keeps the
/// variant from being dropped and its details read as a DuckDB connection string.
/// </para>
/// </summary>
public class DuckHubConnectionParserTests
{
    [Fact]
    public void Resolve_NoVariant_ReturnsTheEffectiveConnectionString()
    {
        Assert.Equal("Data Source=mydb.duckdb;", DuckHubConnectionParser.Resolve(null, "mydb.duckdb"));
    }

    /// <summary>
    /// A refused database must get advice, not just a refusal — but the message names no provider
    /// prefix on purpose. Doing so would put a copy of the component catalog inside this DuckDB
    /// component, unverifiable and stale the day a provider is renamed; it points at
    /// "dtpipe providers", the live list, instead.
    /// </summary>
    [Theory]
    [InlineData("mysql")]
    [InlineData("mariadb")]
    [InlineData("pg")]
    [InlineData("postgres")]
    [InlineData("sqlite")]
    [InlineData("mssql")]
    [InlineData("oracle")]
    public void Resolve_DatabaseVariant_Throws_And_Points_At_The_Live_Provider_List(string variant)
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => DuckHubConnectionParser.Resolve(variant, "Host=127.0.0.1;Database=sales;"));

        Assert.Contains("not a supported connection", ex.Message);
        Assert.Contains("use its own prefix", ex.Message);
        Assert.Contains("dtpipe providers", ex.Message);
    }

    /// <summary>
    /// Object storage is a transport for files, not a relational catalog, so it can never be an
    /// ATTACH target. Failing closed with the working route named is the contract.
    /// </summary>
    [Theory]
    [InlineData("s3", "-i s3://")]
    [InlineData("s3a", "-i s3a://")]
    [InlineData("azure", "-i azure://")]
    [InlineData("az", "-i az://")]
    [InlineData("gs", "--duck-init")]
    [InlineData("https", "--duck-init")]
    public void Resolve_ObjectStorageVariant_Throws_And_Names_The_Working_Route(string variant, string route)
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => DuckHubConnectionParser.Resolve(variant, "bucket/key.parquet"));

        Assert.Contains("not a hub target", ex.Message);
        Assert.Contains(route, ex.Message);
    }

    /// <summary>
    /// An unknown variant is refused before it can reach DuckDB, where it would surface as a raw
    /// parse error.
    /// </summary>
    [Theory]
    [InlineData("excel")]
    [InlineData("bigquery")]
    [InlineData("nonsense")]
    public void Resolve_UnknownVariant_Throws_And_Points_At_DuckInit(string variant)
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => DuckHubConnectionParser.Resolve(variant, "whatever"));

        Assert.Contains("not a supported connection", ex.Message);
        Assert.Contains("--duck-init", ex.Message);
    }

    /// <summary>
    /// Pins the refusal: re-admitting a hub variant must be a deliberate edit that also revisits
    /// this test, not something that slips in because nothing asserted the state.
    /// </summary>
    [Fact]
    public void No_Variant_Is_Accepted_As_A_Hub_Target()
    {
        foreach (var variant in new[] { "mysql", "pg", "sqlite", "mssql", "oracle", "duckdb", "excel", "s3" })
        {
            Assert.Throws<InvalidOperationException>(
                () => DuckHubConnectionParser.Resolve(variant, "Host=localhost;Database=db;"));
        }
    }

    /// <summary>Plain DuckDB targets carry no variant and resolve to their connection string.</summary>
    [Theory]
    [InlineData("memory", "Data Source=:memory:;")]
    [InlineData(":memory:", "Data Source=:memory:;")]
    [InlineData("data/warehouse.duckdb", "Data Source=data/warehouse.duckdb;")]
    public void Resolve_NoVariant_IsNotAffected(string details, string expected)
    {
        Assert.Equal(expected, DuckHubConnectionParser.Resolve(null, details));
        Assert.Equal(expected, DuckHubConnectionParser.Resolve("  ", details));
    }
}
