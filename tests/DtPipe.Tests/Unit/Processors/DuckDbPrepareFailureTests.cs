using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Jobs;
using DuckDB.NET.Data;
using Xunit;

namespace DtPipe.Tests.Unit.Processors;

/// <summary>
/// A query DuckDB refuses reaches a person through the first line of the failure: it must state DuckDB's cause, never the
/// start of the query that was refused.
/// </summary>
public class DuckDbPrepareFailureTests
{
    [Theory]
    [InlineData("SELECT\n  nope_column\nFROM\n  (SELECT 1 AS a) t", "Binder Error")]
    [InlineData("SELECT\n  a\nFROM\n  FROM", "Parser Error")]
    public async Task A_Refused_Query_Is_Shown_As_DuckDBs_Cause_Not_As_The_Start_Of_The_Query(string query, string cause)
    {
        await using var conn = new DuckDBConnection("DataSource=:memory:");
        await conn.OpenAsync();
        using var reader = new DuckDbArrowResultReader(conn, query);

        var ex = Assert.Throws<InvalidOperationException>(() => reader.Prepare());

        var shown = ShownFailure.Of(ex);
        Assert.Contains(cause, shown);
        Assert.False(shown.TrimStart().StartsWith("SELECT", StringComparison.Ordinal), shown);
    }
}
