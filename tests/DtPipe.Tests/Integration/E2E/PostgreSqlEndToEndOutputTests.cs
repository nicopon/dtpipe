using System.Globalization;
using System.Text;
using DtPipe.Tests.Fixtures;
using DtPipe.Tests.Helpers;
using DuckDB.NET.Data;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace DtPipe.Tests.Integration.E2E;

/// <summary>
/// A PostgreSQL query and the output it gives through the command line, with no step and behind a template that reads
/// another column, to a writer of rows (<c>jsonl:</c>), of batches (<c>parquet:</c>) and a database writer
/// (<c>sqlite:</c>): what a run writes whatever path a cell takes between the reader and the writer.
/// </summary>
[Trait("Category", "Integration")]
[Collection("Docker Integration Tests")]
public sealed class PostgreSqlEndToEndOutputTests : IAsyncLifetime
{
    private const string Table = "e2e_output";
    private readonly GlobalDatabaseFixture _fixture;
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-e2e-pg-").FullName;
    private string? _connectionString;

    public PostgreSqlEndToEndOutputTests(GlobalDatabaseFixture fixture) => _fixture = fixture;

    public async ValueTask InitializeAsync()
    {
        _connectionString = _fixture.PostgresConnectionString;
        if (_connectionString is null) return;

        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var cmd = connection.CreateCommand();
        cmd.CommandText =
            $"DROP TABLE IF EXISTS {Table}; " +
            $"CREATE TABLE {Table} (id integer, name text, amount numeric(10,2), ts timestamp, flag boolean); " +
            $"INSERT INTO {Table} VALUES " +
            "(1, 'Ann, \"A\"', 12.50, '2024-01-02 03:04:05', true), " +
            "(2, 'Bob', NULL, '2024-02-03 04:05:06.789', false), " +
            "(3, 'Zoé', -3.25, '2024-03-04 05:06:07', true);";
        await cmd.ExecuteNonQueryAsync();
    }

    public ValueTask DisposeAsync()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
        return ValueTask.CompletedTask;
    }

    [Theory]
    [InlineData("none", "jsonl")]
    [InlineData("none", "parquet")]
    [InlineData("none", "sqlite")]
    [InlineData("cross", "jsonl")]
    [InlineData("cross", "parquet")]
    [InlineData("cross", "sqlite")]
    public async Task A_PostgreSql_Query_Writes_The_Same_Output_Through_Each_Route(string step, string writer)
    {
        if (!DockerHelper.IsAvailable() || _connectionString is null) return;

        string[] steps = step == "cross" ? ["--format", "label:{name}#{id}"] : [];
        var target = Path.Combine(_dir, $"out.{writer}");
        string[] output = writer == "sqlite" ? ["-o", $"sqlite:{target}", "-t", "t"] : ["-o", $"{writer}:{target}"];

        var (code, text) = await ConsoleSerialLock.CaptureAsync(() => Program.Main([
            "-i", $"pg:{_connectionString}", "-q", $"SELECT * FROM {Table} ORDER BY id", .. steps, .. output, "--no-stats"]));
        Assert.True(code == 0, text);

        var written = writer switch
        {
            "parquet" => ReadParquet(target),
            "sqlite" => ReadSqlite(target),
            _ => File.ReadAllText(target).ReplaceLineEndings("\n"),
        };
        AssertOutput($"{step}/{writer}", written);
    }

    private static string ReadParquet(string path)
    {
        using var duck = new DuckDBConnection("Data Source=:memory:");
        duck.Open();
        var text = new StringBuilder();
        using (var describe = duck.CreateCommand())
        {
            describe.CommandText = $"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{path}'))";
            using var columns = describe.ExecuteReader();
            var header = new List<string>();
            while (columns.Read()) header.Add($"{columns.GetString(0)}:{columns.GetString(1)}");
            text.Append(string.Join('|', header)).Append('\n');
        }
        using var select = duck.CreateCommand();
        select.CommandText = $"SELECT COLUMNS(*)::VARCHAR FROM read_parquet('{path}')";
        using var rows = select.ExecuteReader();
        while (rows.Read())
        {
            var cells = new string[rows.FieldCount];
            for (var i = 0; i < cells.Length; i++)
                cells[i] = rows.IsDBNull(i) ? "∅" : rows.GetString(i);
            text.Append(string.Join('|', cells)).Append('\n');
        }
        return text.ToString();
    }

    /// <summary>The declared type of each column, then each row, every cell with the CLR type its storage class reads as.</summary>
    private static string ReadSqlite(string path)
    {
        using var sqlite = new SqliteConnection($"Data Source={path};Pooling=False");
        sqlite.Open();
        var text = new StringBuilder();
        using (var info = sqlite.CreateCommand())
        {
            info.CommandText = "SELECT name, type FROM pragma_table_info('t')";
            using var columns = info.ExecuteReader();
            var header = new List<string>();
            while (columns.Read()) header.Add($"{columns.GetString(0)}:{columns.GetString(1)}");
            text.Append(string.Join('|', header)).Append('\n');
        }
        using var select = sqlite.CreateCommand();
        select.CommandText = "SELECT * FROM t";
        using var rows = select.ExecuteReader();
        while (rows.Read())
        {
            var cells = new string[rows.FieldCount];
            for (var i = 0; i < cells.Length; i++)
                cells[i] = rows.IsDBNull(i)
                    ? "∅"
                    : $"{rows.GetValue(i).GetType().Name} {Convert.ToString(rows.GetValue(i), CultureInfo.InvariantCulture)}";
            text.Append(string.Join('|', cells)).Append('\n');
        }
        return text.ToString();
    }

    // A raw literal holds every line of an output but the newline that ends the last.
    private static void AssertOutput(string key, string output) => Assert.Equal(ExpectedOutputs[key] + "\n", output);

    /// <summary>What each case writes, read off the files of a run on rows and batches alike.</summary>
    private static readonly Dictionary<string, string> ExpectedOutputs = new()
    {
        ["none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["none/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.25|2024-03-04 05:06:07|true
            """",
        ["none/sqlite"] = """"
            id:INTEGER|name:TEXT|amount:REAL|ts:TEXT|flag:INTEGER
            Int64 1|String Ann, "A"|Double 12.5|String 2024-01-02 03:04:05|Int64 1
            Int64 2|String Bob|∅|String 2024-02-03 04:05:06.789|Int64 0
            Int64 3|String Zoé|Double -3.25|String 2024-03-04 05:06:07|Int64 1
            """",
        ["cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["cross/sqlite"] = """"
            id:INTEGER|name:TEXT|amount:REAL|ts:TEXT|flag:INTEGER|label:TEXT
            Int64 1|String Ann, "A"|Double 12.5|String 2024-01-02 03:04:05|Int64 1|String Ann, "A"#1
            Int64 2|String Bob|∅|String 2024-02-03 04:05:06.789|Int64 0|String Bob#2
            Int64 3|String Zoé|Double -3.25|String 2024-03-04 05:06:07|Int64 1|String Zoé#3
            """",
    };
}
