using AwesomeAssertions;
using DtPipe.Tests.Helpers;
using DuckDB.NET.Data;
using Microsoft.Data.Sqlite;
using Xunit;

namespace DtPipe.Tests.Unit.EndToEnd;

/// <summary>
/// Two columns of one name, as a join gives them: what keeps a place for each of them, or acts on both, takes them, and what
/// can hold or read only one refuses them by their name, rather than lose the other in code 0.
/// </summary>
[Collection("console-serial")]
public sealed class SameNameColumnsTests : IDisposable
{
    private const string Twice = "SELECT 11 AS a, 22 AS a, 33 AS b, [7, 8] AS l";

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-same-name-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    [Theory]
    [InlineData("--project", "a")]
    [InlineData("--rename", "a:c")]
    [InlineData("--format", "c:<{a}>")]
    [InlineData("--fake", "c:{a}!")]
    [InlineData("--fake", "c:name.firstName", "--fake-seed-column", "a")]
    [InlineData("--compute", "a:9")]
    [InlineData("--compute", "c:row.a")]
    [InlineData("--filter", "row.a == 22")]
    [InlineData("--expand", "[row]")]
    [InlineData("--expand", "[{ ...row, b: 1 }]")]
    [InlineData("--expand", "row.l.map(x => ({ ...row, b: x }))")]
    [InlineData("--expand", "[{ a: 1, b: 2, l: [] }]", "--expand-types", "a:string")]
    [InlineData("--window-count", "1", "--window-script", "rows")]
    [InlineData("--window-key", "a", "--window-script", "[]")]
    public async Task A_Step_That_Reads_Or_Writes_One_Of_Them_Refuses_The_Name(params string[] step)
    {
        var (code, output) = await PipeRun.RunAsync(["-i", "duck::memory:", "--query", Twice, .. step, "-o", $"csv:{Path.Combine(_dir, "out.csv")}", "--no-stats"]);

        code.Should().Be(1, output);
        output.Should().Contain("'a'").And.Contain("AS");
    }

    [Theory]
    [InlineData("a,a,b|11,22,33")]
    [InlineData("b|33", "--drop", "a")]
    [InlineData("a,a,b|**,**,33", "--mask", "a:**")]
    [InlineData("a,a,b|,,33", "--null", "a")]
    [InlineData("a,a,b|11,22,33", "--not-null", "a")]
    [InlineData("a,a,b|x,x,33", "--overwrite", "a:x")]
    [InlineData("a,a,b|<33>,<33>,33", "--format", "a:<{b}>")]
    [InlineData("a,a,b|33!,33!,33", "--fake", "a:{b}!")]
    [InlineData("a,a,b,c|11,22,33,34", "--compute", "c:row.b + 1")]
    [InlineData("a,a,b|11,22,33", "--filter", "row.b == 33")]
    [InlineData("b|33", "--project", "b")]
    public async Task What_Keeps_Or_Changes_Both_Takes_Them(string expected, params string[] step)
    {
        var target = Path.Combine(_dir, "out.csv");
        var (code, output) = await PipeRun.RunAsync(
            ["-i", "duck::memory:", "--query", "SELECT '11' AS a, '22' AS a, 33 AS b", .. step, "-o", $"csv:{target}", "--no-stats"]);

        code.Should().Be(0, output);
        string.Join('|', await File.ReadAllLinesAsync(target, TestContext.Current.CancellationToken)).Should().Be(expected);
    }

    /// <summary>A table keeps its rows whatever the strategy, and a sample refuses what the run does.</summary>
    [Theory]
    [InlineData("jsonl", null)]
    [InlineData("sqlite", "Append")]
    [InlineData("sqlite", "Truncate")]
    [InlineData("sqlite", "Recreate")]
    [InlineData("duck", "Append")]
    [InlineData("duck", "Truncate")]
    [InlineData("duck", "Recreate")]
    public async Task A_Target_That_Places_By_Name_Refuses_Them_Untouched(string kind, string? strategy)
    {
        var target = Path.Combine(_dir, $"out.{kind}");
        string[] to = ["-o", $"{kind}:{target}", .. strategy is null ? Array.Empty<string>() : ["--table", "t", "--strategy", strategy], "--no-stats"];
        if (strategy is not null) Execute(kind, target, "CREATE TABLE t (a INTEGER, b INTEGER)", "INSERT INTO t VALUES (1, 3)");

        foreach (var source in new[] { "SELECT 11 AS a, 22 AS a, 33 AS b", "SELECT 11 AS a, 33 AS b, 22 AS a" })
            foreach (var sample in new[] { Array.Empty<string>(), ["--dry-run", "1"] })
            {
                var (code, output) = await PipeRun.RunAsync(["-i", "duck::memory:", "--query", source, .. sample, .. to]);

                code.Should().Be(1, output);
                output.Should().Contain("'a'").And.Contain("AS").And.NotContain("Missing in target");
            }

        if (strategy is null) File.Exists(target).Should().BeFalse();
        else Execute(kind, target, "SELECT a * 10 + b FROM t").Should().Be(13L);
    }

    /// <summary>A database takes names of any case for one, and a column its table lacks is written nowhere, once or twice.</summary>
    [Theory]
    [InlineData("sqlite")]
    [InlineData("duck")]
    public async Task A_Table_Is_Asked_Which_Of_Its_Columns_They_Fill(string kind)
    {
        var target = Path.Combine(_dir, $"out.{kind}");
        Execute(kind, target, "CREATE TABLE t (a VARCHAR, b VARCHAR)", "CREATE TABLE u (b INTEGER)");
        var csv = Path.Combine(_dir, "in.csv");
        await File.WriteAllTextAsync(csv, "a,A,b\n11,22,33\n", TestContext.Current.CancellationToken);

        var (code, output) = await PipeRun.RunAsync(["-i", csv, "-o", $"{kind}:{target}", "--table", "t", "--no-stats"]);
        code.Should().Be(1, output);
        output.Should().Contain("'a'").And.Contain("'A'");
        Execute(kind, target, "SELECT count(*) FROM t").Should().Be(0L);

        foreach (var sample in new[] { ["--dry-run", "1"], Array.Empty<string>() })
        {
            (code, output) = await PipeRun.RunAsync(
                ["-i", "duck::memory:", "--query", "SELECT 11 AS a, 22 AS a, 33 AS b", .. sample, "-o", $"{kind}:{target}", "--table", "u", "--no-stats"]);
            code.Should().Be(0, output);
        }
        Execute(kind, target, "SELECT b FROM u").Should().Be(33L);
    }

    private static long? Execute(string kind, string path, params string[] statements)
    {
        using System.Data.Common.DbConnection connection = kind == "duck"
            ? new DuckDBConnection($"Data Source={path}")
            : new SqliteConnection($"Data Source={path};Pooling=False");
        connection.Open();
        object? last = null;
        foreach (var statement in statements)
        {
            using var command = connection.CreateCommand();
            command.CommandText = statement;
            last = command.ExecuteScalar();
        }
        return last is null or DBNull ? null : Convert.ToInt64(last);
    }
}
