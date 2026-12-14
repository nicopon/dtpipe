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
    private sealed class DialectWithoutPushdown : ISqlDialect
    {
        public string Normalize(string identifier) => identifier;
        public string Quote(string identifier) => $"\"{identifier}\"";
        public bool NeedsQuoting(string identifier) => false;
        public string BuildStagingMerge(MergeSpec spec) => "";
    }

    private static readonly ISqlDialect[] Dialects =
    [
        new PostgreSqlDialect(), new DuckDbDialect(), new MySqlDialect(), new SqliteDialect(), new OracleDialect(), new SqlServerDialect(),
    ];

    public static TheoryData<ISqlDialect, string, string> TableBounds() => new()
    {
        { new PostgreSqlDialect(), "\"orders\"", "SELECT * FROM \"orders\" LIMIT 20" },
        { new DuckDbDialect(), "\"orders\"", "SELECT * FROM \"orders\" LIMIT 20" },
        { new MySqlDialect(), "`orders`", "SELECT * FROM `orders` LIMIT 20" },
        { new SqliteDialect(), "\"orders\"", "SELECT * FROM \"orders\" LIMIT 20" },
        { new OracleDialect(), "\"ORDERS\"", "SELECT * FROM \"ORDERS\" FETCH FIRST 20 ROWS ONLY" },
        { new SqlServerDialect(), "[orders]", "SELECT TOP (20) * FROM [orders]" },
    };

    public static TheoryData<ISqlDialect, string> TrailingClauses() => new()
    {
        { new PostgreSqlDialect(), "LIMIT 20" },
        { new DuckDbDialect(), "LIMIT 20" },
        { new MySqlDialect(), "LIMIT 20" },
        { new SqliteDialect(), "LIMIT 20" },
        { new OracleDialect(), "FETCH FIRST 20 ROWS ONLY" },
    };

    [Fact]
    public void A_Dialect_That_Does_Not_Bound_Declines()
    {
        ISqlDialect dialect = new DialectWithoutPushdown();
        dialect.TryApplyPushdown(new SourceQuerySpec("SELECT 1", "\"t\""), new ScanPushdown(10)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(TableBounds))]
    public void A_Table_Is_Bounded_In_The_Dialects_Own_Syntax(ISqlDialect dialect, string quotedTable, string expected)
    {
        dialect.TryApplyPushdown(new SourceQuerySpec($"SELECT * FROM {quotedTable}", quotedTable), new ScanPushdown(20))
            .Should().Be(expected);
    }

    [Theory]
    [MemberData(nameof(TrailingClauses))]
    public void A_Query_Is_Bounded_After_Its_Last_Clause_Never_Inside_A_Derived_Table(ISqlDialect dialect, string clause)
    {
        const string ordered = "SELECT a.id, b.id FROM a JOIN b ON a.id = b.id ORDER BY a.id DESC";
        dialect.TryApplyPushdown(new SourceQuerySpec(ordered), new ScanPushdown(20))
            .Should().Be($"{ordered}\n{clause}");

        const string cte = "WITH cte AS (SELECT 1 AS id LIMIT 5) SELECT id FROM cte";
        dialect.TryApplyPushdown(new SourceQuerySpec(cte), new ScanPushdown(20))
            .Should().Be($"{cte}\n{clause}");
    }

    [Fact]
    public void A_Trailing_Semicolon_Is_Dropped_And_The_Bound_Takes_A_Line_Of_Its_Own()
    {
        var pg = new PostgreSqlDialect();

        pg.TryApplyPushdown(new SourceQuerySpec("  -- head\nSELECT 1 AS a; /* tail */ "), new ScanPushdown(5))
            .Should().Be("-- head\nSELECT 1 AS a\nLIMIT 5");

        pg.TryApplyPushdown(new SourceQuerySpec("SELECT 1 AS a -- trailing comment"), new ScanPushdown(5))
            .Should().Be("SELECT 1 AS a\nLIMIT 5");

        new MySqlDialect().TryApplyPushdown(new SourceQuerySpec("SELECT 1 AS a # mysql comment"), new ScanPushdown(5))
            .Should().Be("SELECT 1 AS a # mysql comment\nLIMIT 5");
    }

    [Fact]
    public void Sql_Server_Bounds_An_Ordered_Query_With_Offset_Fetch_And_Any_Other_With_Top()
    {
        var mssql = new SqlServerDialect();

        const string ordered = "WITH cte AS (SELECT id FROM orders) SELECT id FROM cte ORDER /* c */ BY id";
        mssql.TryApplyPushdown(new SourceQuerySpec(ordered), new ScanPushdown(10))
            .Should().Be($"{ordered}\nOFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY");

        const string windowed = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM [orders] WHERE [status] = 'OPEN'";
        mssql.TryApplyPushdown(new SourceQuerySpec(windowed), new ScanPushdown(10))
            .Should().Be($"SELECT TOP (10) * FROM ({windowed}\n) AS dtp_q");

        mssql.TryApplyPushdown(new SourceQuerySpec("WITH cte AS (SELECT 1 AS id) SELECT id FROM cte"), new ScanPushdown(10))
            .Should().BeNull();
        mssql.TryApplyPushdown(new SourceQuerySpec("SELECT id FROM orders ORDER BY id OPTION (RECOMPILE)"), new ScanPushdown(10))
            .Should().BeNull();
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0)]
    [InlineData(-5)]
    public void A_Limit_That_Is_Not_Positive_Is_Not_Pushed(int? limit)
    {
        foreach (var dialect in Dialects)
            dialect.TryApplyPushdown(new SourceQuerySpec("SELECT 1", "\"t\""), new ScanPushdown(limit)).Should().BeNull();
    }

    [Theory]
    [InlineData("SELECT * FROM t LIMIT 5")]
    [InlineData("SELECT * FROM t ORDER BY id OFFSET 10 ROWS")]
    [InlineData("SELECT * FROM t FETCH FIRST 5 ROWS ONLY")]
    [InlineData("SELECT TOP 5 * FROM t ORDER BY id")]
    [InlineData("SELECT * FROM t ORDER BY id FOR UPDATE")]
    [InlineData("SELECT * INTO t2 FROM t")]
    [InlineData("SHOW TABLES")]
    [InlineData("PRAGMA table_info('orders')")]
    [InlineData("EXEC dbo.my_proc")]
    [InlineData("VALUES (1, 2)")]
    [InlineData("(SELECT 1)")]
    [InlineData("SELECT 1; SELECT 2")]
    [InlineData("/*!50000 SELECT 1 */")]
    [InlineData("/* outer /* inner */ */ SELECT 1")]
    [InlineData("SELECT q'[it's]' FROM dual")]
    [InlineData("SELECT 'don\\'t' AS note")]
    [InlineData("SELECT $$x$$ AS body")]
    [InlineData("SELECT 'unterminated")]
    [InlineData("SELECT (1")]
    public void A_Query_The_Bound_Cannot_Follow_Exactly_Is_Left_To_The_Engine(string query)
    {
        foreach (var dialect in Dialects)
            dialect.TryApplyPushdown(new SourceQuerySpec(query), new ScanPushdown(10)).Should().BeNull(dialect.GetType().Name);
    }
}
