using AwesomeAssertions;
using DtPipe.Adapters.DuckDB;
using DtPipe.Adapters.MySql;
using DtPipe.Adapters.Oracle;
using DtPipe.Adapters.PostgreSQL;
using DtPipe.Adapters.SqlServer;
using DtPipe.Adapters.Sqlite;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Dialects;

public sealed class SqlDialectPushdownTests
{
    private sealed class DefaultDialectStub : ISqlDialect
    {
        public string Normalize(string identifier) => identifier;
        public string Quote(string identifier) => $"\"{identifier}\"";
        public bool NeedsQuoting(string identifier) => false;
        public string BuildStagingMerge(MergeSpec spec) => "";
    }

    public static TheoryData<ISqlDialect, string, string, string> LimitDialects() => new()
    {
        { new PostgreSqlDialect(), "\"orders\"", "SELECT * FROM \"orders\" LIMIT 20", "AS dtp_q LIMIT 20" },
        { new DuckDbDialect(), "\"orders\"", "SELECT * FROM \"orders\" LIMIT 20", "AS dtp_q LIMIT 20" },
        { new MySqlDialect(), "`orders`", "SELECT * FROM `orders` LIMIT 20", "AS dtp_q LIMIT 20" },
        { new SqliteDialect(), "\"orders\"", "SELECT * FROM \"orders\" LIMIT 20", "AS dtp_q LIMIT 20" },
    };

    [Fact]
    public void DefaultInterfaceImplementation_ReturnsNull()
    {
        ISqlDialect dialect = new DefaultDialectStub();
        dialect.TryApplyPushdown(new SourceQuerySpec("SELECT 1", "\"t\""), new ScanPushdown(10)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(LimitDialects))]
    public void StandardLimitDialects_TableSource_RewritesDirectly(
        ISqlDialect dialect, string quotedTable, string expectedSql, string _)
    {
        var result = dialect.TryApplyPushdown(
            new SourceQuerySpec($"SELECT * FROM {quotedTable}", quotedTable),
            new ScanPushdown(20));

        result.Should().Be(expectedSql);
    }

    [Theory]
    [MemberData(nameof(LimitDialects))]
    public void StandardLimitDialects_SimpleQuery_WrapsWithAsAlias(
        ISqlDialect dialect, string _, string __, string expectedSuffix)
    {
        var result = dialect.TryApplyPushdown(
            new SourceQuerySpec("SELECT id, name FROM orders WHERE active = 1"),
            new ScanPushdown(20));

        result.Should().Be($"SELECT * FROM (SELECT id, name FROM orders WHERE active = 1\n) {expectedSuffix}");
    }

    [Fact]
    public void OracleDialect_TableAndQuery_UseFetchFirstWithoutAs()
    {
        var dialect = new OracleDialect();

        dialect.TryApplyPushdown(
            new SourceQuerySpec("SELECT * FROM \"ORDERS\"", "\"ORDERS\""),
            new ScanPushdown(20))
            .Should().Be("SELECT * FROM \"ORDERS\" FETCH FIRST 20 ROWS ONLY");

        dialect.TryApplyPushdown(
            new SourceQuerySpec("SELECT id FROM orders ORDER BY id DESC"),
            new ScanPushdown(20))
            .Should().Be("SELECT * FROM (SELECT id FROM orders ORDER BY id DESC\n) dtp_q FETCH FIRST 20 ROWS ONLY");
    }

    [Fact]
    public void SqlServerDialect_TableAndSimpleQuery_UseTop()
    {
        var dialect = new SqlServerDialect();

        dialect.TryApplyPushdown(
            new SourceQuerySpec("SELECT * FROM [orders]", "[orders]"),
            new ScanPushdown(20))
            .Should().Be("SELECT TOP (20) * FROM [orders]");

        dialect.TryApplyPushdown(
            new SourceQuerySpec("SELECT id FROM [orders] WHERE [status] = 'OPEN'"),
            new ScanPushdown(20))
            .Should().Be("SELECT TOP (20) * FROM (SELECT id FROM [orders] WHERE [status] = 'OPEN'\n) AS dtp_q");
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0)]
    [InlineData(-5)]
    public void NonPositiveLimit_ReturnsNull(int? limit)
    {
        new PostgreSqlDialect().TryApplyPushdown(new SourceQuerySpec("SELECT 1", "\"t\""), new ScanPushdown(limit)).Should().BeNull();
        new OracleDialect().TryApplyPushdown(new SourceQuerySpec("SELECT 1", "\"t\""), new ScanPushdown(limit)).Should().BeNull();
        new SqlServerDialect().TryApplyPushdown(new SourceQuerySpec("SELECT 1", "[t]"), new ScanPushdown(limit)).Should().BeNull();
    }

    [Fact]
    public void TrailingSemicolonAndComments_AreHandledSafely()
    {
        var pg = new PostgreSqlDialect();

        pg.TryApplyPushdown(new SourceQuerySpec("  -- head\nSELECT 1 AS a; /* tail */ "), new ScanPushdown(5))
            .Should().Be("SELECT * FROM (-- head\nSELECT 1 AS a\n) AS dtp_q LIMIT 5");

        pg.TryApplyPushdown(new SourceQuerySpec("SELECT 1 AS a -- trailing comment without newline"), new ScanPushdown(5))
            .Should().Be("SELECT * FROM (SELECT 1 AS a -- trailing comment without newline\n) AS dtp_q LIMIT 5");
    }

    [Fact]
    public void WithCte_AllowedExceptSqlServer()
    {
        const string cte = "WITH cte AS (SELECT 1 AS id) SELECT id FROM cte";

        new PostgreSqlDialect().TryApplyPushdown(new SourceQuerySpec(cte), new ScanPushdown(10))
            .Should().Be($"SELECT * FROM ({cte}\n) AS dtp_q LIMIT 10");
        new DuckDbDialect().TryApplyPushdown(new SourceQuerySpec(cte), new ScanPushdown(10))
            .Should().Be($"SELECT * FROM ({cte}\n) AS dtp_q LIMIT 10");
        new MySqlDialect().TryApplyPushdown(new SourceQuerySpec(cte), new ScanPushdown(10))
            .Should().Be($"SELECT * FROM ({cte}\n) AS dtp_q LIMIT 10");
        new SqliteDialect().TryApplyPushdown(new SourceQuerySpec(cte), new ScanPushdown(10))
            .Should().Be($"SELECT * FROM ({cte}\n) AS dtp_q LIMIT 10");
        new OracleDialect().TryApplyPushdown(new SourceQuerySpec(cte), new ScanPushdown(10))
            .Should().Be($"SELECT * FROM ({cte}\n) dtp_q FETCH FIRST 10 ROWS ONLY");

        new SqlServerDialect().TryApplyPushdown(new SourceQuerySpec(cte), new ScanPushdown(10))
            .Should().BeNull();
    }

    [Fact]
    public void SqlServerDialect_TopLevelOrderByRejected_NestedOrderByAllowed()
    {
        var mssql = new SqlServerDialect();

        mssql.TryApplyPushdown(new SourceQuerySpec("SELECT id FROM orders ORDER BY id"), new ScanPushdown(10))
            .Should().BeNull();

        mssql.TryApplyPushdown(new SourceQuerySpec("SELECT id FROM orders ORDER /* c */ BY id"), new ScanPushdown(10))
            .Should().BeNull();

        const string windowed = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM orders";
        mssql.TryApplyPushdown(new SourceQuerySpec(windowed), new ScanPushdown(10))
            .Should().Be($"SELECT TOP (10) * FROM ({windowed}\n) AS dtp_q");

        const string subOrdered = "SELECT * FROM (SELECT TOP 100 id FROM orders ORDER BY id) AS s";
        mssql.TryApplyPushdown(new SourceQuerySpec(subOrdered), new ScanPushdown(10))
            .Should().Be($"SELECT TOP (10) * FROM ({subOrdered}\n) AS dtp_q");
    }

    [Theory]
    [InlineData("SHOW TABLES")]
    [InlineData("DESCRIBE orders")]
    [InlineData("PRAGMA table_info('orders')")]
    [InlineData("EXPLAIN SELECT * FROM orders")]
    [InlineData("EXEC dbo.my_proc")]
    [InlineData("VALUES (1, 2)")]
    [InlineData("SELECT 1; SELECT 2")]
    [InlineData("/*!50000 SELECT 1 */")]
    [InlineData("/* outer /* inner */ */ SELECT 1")]
    [InlineData("SELECT q'[hello]' FROM dual")]
    [InlineData("SELECT 'unterminated")]
    [InlineData("SELECT (1")]
    public void UnsafeOrNonWrappableQueries_ReturnNull(string query)
    {
        new PostgreSqlDialect().TryApplyPushdown(new SourceQuerySpec(query), new ScanPushdown(10)).Should().BeNull();
        new MySqlDialect().TryApplyPushdown(new SourceQuerySpec(query), new ScanPushdown(10)).Should().BeNull();
        new SqlServerDialect().TryApplyPushdown(new SourceQuerySpec(query), new ScanPushdown(10)).Should().BeNull();
    }

    [Fact]
    public void MySqlBackslashEscapes_And_PostgresArraySubscript_DoNotBreakScanner()
    {
        const string mysqlQuery = "SELECT * FROM t WHERE note = 'don\\'t; ORDER BY x'";
        new MySqlDialect().TryApplyPushdown(new SourceQuerySpec(mysqlQuery), new ScanPushdown(5))
            .Should().Be($"SELECT * FROM ({mysqlQuery}\n) AS dtp_q LIMIT 5");

        const string pgArray = "SELECT ARRAY['a]b', 'c'] AS arr FROM t";
        new PostgreSqlDialect().TryApplyPushdown(new SourceQuerySpec(pgArray), new ScanPushdown(5))
            .Should().Be($"SELECT * FROM ({pgArray}\n) AS dtp_q LIMIT 5");
    }
}
