using System.Text.Json;
using AwesomeAssertions;
using DtPipe.Tests.Helpers;
using Microsoft.Data.Sqlite;
using Xunit;

namespace DtPipe.Tests.Unit.Cursor;

/// <summary>
/// The column <c>--cursor</c> names: the one spelled so, else the one that differs by case alone. A name that stands for none or
/// for several stops the run and its sample alike, before the target is touched: the greatest value of another column would have
/// the next run skip rows or read them again.
/// </summary>
[Collection("console-serial")]
public sealed class CursorColumnTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-cursor-column-").FullName;

    private string State => Path.Combine(_dir, "state.json");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_dir, recursive: true);
    }

    [Theory]
    [InlineData("SELECT i AS id, 905 - i AS \"ID\" FROM range(5, 7) t(i)", "id", "6")]
    [InlineData("SELECT i AS id, 905 - i AS \"ID\" FROM range(5, 7) t(i)", "ID", "900")]
    [InlineData("SELECT i AS id, 905 - i AS n FROM range(5, 7) t(i)", "ID", "6")]
    public async Task The_Value_Kept_Is_The_Greatest_Of_The_Column_Named(string query, string cursor, string expected)
    {
        var (code, output) = await PipeRun.RunAsync(
            "-i", "duck::memory:", "--query", query, "--cursor", cursor, "--state", State, "-o", $"csv:{Path.Combine(_dir, "out.csv")}", "--no-stats");

        code.Should().Be(0, output);
        using var state = JsonDocument.Parse(await File.ReadAllTextAsync(State, TestContext.Current.CancellationToken));
        state.RootElement.GetProperty("cursor").GetProperty("value").GetString().Should().Be(expected);
    }

    [Theory]
    [InlineData("SELECT 1 AS a, 2 AS a, 3 AS b", "a", "2 columns")]
    [InlineData("SELECT 1 AS id, 2 AS \"ID\", 3 AS b", "Id", "'id', 'ID'")]
    [InlineData("SELECT 1 AS a, 3 AS b", "nope", "a, b")]
    public async Task A_Name_That_Tells_No_Column_Is_Refused_Before_The_Target_Is_Touched(string query, string cursor, string told)
    {
        var target = Path.Combine(_dir, "t.db");
        Execute(target, "CREATE TABLE t (b INTEGER)");
        Execute(target, "INSERT INTO t VALUES (7)");

        foreach (var sample in new[] { Array.Empty<string>(), ["--dry-run", "1"] })
        {
            var (code, output) = await PipeRun.RunAsync(
                ["-i", "duck::memory:", "--query", query, "--cursor", cursor, "--state", State,
                 "-o", $"sqlite:{target}", "--table", "t", "--pre-exec", "DELETE FROM t", "--no-stats", .. sample]);

            code.Should().Be(1, output);
            output.Should().Contain($"--cursor names '{cursor}'").And.Contain(told);
            Execute(target, "SELECT count(*) FROM t").Should().Be(1L);
            File.Exists(State).Should().BeFalse();
        }
    }

    private static object? Execute(string path, string sql)
    {
        using var connection = new SqliteConnection($"Data Source={path}");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }
}
