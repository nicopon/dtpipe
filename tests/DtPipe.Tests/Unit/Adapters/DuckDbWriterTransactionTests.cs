using Apache.Arrow;
using AwesomeAssertions;
using DtPipe.Adapters.DuckDB;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters;

/// <summary>
/// The duck writer runs in one transaction: a run that does not complete leaves the target as it was,
/// whatever its strategy did to it and however many rows the appender had already flushed, and a hook
/// that follows a failed run keeps its own effect.
/// </summary>
public sealed class DuckDbWriterTransactionTests : IDisposable
{
    // Past the appender's own flush threshold, so rows reach the table before the run ends.
    private const int RowsPastAnAppenderFlush = 300_000;

    private static readonly PipeColumnInfo[] Columns = [new("id", typeof(int), false), new("name", typeof(string), true)];

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-duck-tx-").FullName;
    private readonly string _connectionString;

    public DuckDbWriterTransactionTests()
    {
        _connectionString = $"Data Source={Path.Combine(_dir, "target.duckdb")}";
        Execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name VARCHAR); INSERT INTO t VALUES (1, 'old'), (2, 'kept')");
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData(DuckDbWriteStrategy.Append)]
    [InlineData(DuckDbWriteStrategy.Truncate)]
    [InlineData(DuckDbWriteStrategy.DeleteThenInsert)]
    [InlineData(DuckDbWriteStrategy.Recreate)]
    [InlineData(DuckDbWriteStrategy.Upsert)]
    [InlineData(DuckDbWriteStrategy.Ignore)]
    public async Task A_Run_That_Does_Not_Complete_Leaves_The_Target_As_It_Was(DuckDbWriteStrategy strategy)
    {
        await using (var writer = Writer(strategy))
        {
            await writer.InitializeAsync(Columns);
            await writer.WriteRecordBatchAsync(Batch(firstId: 1_000, RowsPastAnAppenderFlush));
            // No CompleteAsync: the engine disposes the writer of a failed or cancelled run.
        }

        Rows().Should().Equal((1, "old"), (2, "kept"));
        Scalar("SELECT count(*) FROM duckdb_constraints() WHERE table_name = 't' AND constraint_type = 'PRIMARY KEY'")
            .Should().Be(1, "a Recreate that does not complete gives the table back with its key");
    }

    [Fact]
    public async Task A_Recreate_Whose_Create_Fails_Gives_The_Table_Back_And_Says_Why()
    {
        // DuckDB refuses a PRIMARY KEY over a LIST column, after the DROP of the table it replaces.
        Execute("DROP TABLE t; CREATE TABLE t (id INTEGER, tags INTEGER[]); INSERT INTO t VALUES (1, [1, 2])");
        PipeColumnInfo[] columns = [new("id", typeof(int), false), new("tags", typeof(int[]), true)];

        await using (var writer = Writer(DuckDbWriteStrategy.Recreate, key: "tags"))
        {
            var init = async () => await writer.InitializeAsync(columns);
            (await init.Should().ThrowAsync<InvalidOperationException>())
                .WithMessage("*PRIMARY KEY (tags)*without --key*");
        }

        Scalar("SELECT count(*) FROM t WHERE id = 1").Should().Be(1);
    }

    [Fact]
    public async Task A_Hook_After_A_Failed_Run_Keeps_Its_Effect_While_The_Run_Is_Rolled_Back()
    {
        await using (var writer = Writer(DuckDbWriteStrategy.Truncate))
        {
            await writer.InitializeAsync(Columns);
            await writer.WriteRecordBatchAsync(Batch(firstId: 1_000, 10));
            await writer.ExecuteCommandAsync("CREATE TABLE run_log AS SELECT 'failed' AS outcome");
        }

        Rows().Should().Equal((1, "old"), (2, "kept"));
        Scalar("SELECT count(*) FROM run_log").Should().Be(1);
    }

    [Fact]
    public async Task An_Upsert_Merges_In_The_Run_And_Leaves_No_Staging_Table()
    {
        await using (var writer = Writer(DuckDbWriteStrategy.Upsert))
        {
            await writer.InitializeAsync(Columns);
            await writer.WriteRecordBatchAsync(new List<object?[]> { new object?[] { 1, "new" }, new object?[] { 3, "added" } }
                .ToRecordBatch(Columns));
            await writer.CompleteAsync();
        }

        Rows().Should().Equal((1, "new"), (2, "kept"), (3, "added"));
        Scalar("SELECT count(*) FROM duckdb_tables()").Should().Be(1);
    }

    private DuckDbDataWriter Writer(DuckDbWriteStrategy strategy, string? key = null) =>
        new(_connectionString, new DuckDbWriterOptions { Table = "t", Strategy = strategy, Key = key },
            NullLogger<DuckDbDataWriter>.Instance, DuckDbTypeConverter.Instance);

    private static RecordBatch Batch(int firstId, int count)
    {
        var ids = new Int32Array.Builder();
        var names = new StringArray.Builder();
        for (var i = 0; i < count; i++)
        {
            ids.Append(firstId + i);
            names.Append("new");
        }
        return new RecordBatch(ArrowSchemaFactory.Create(Columns), [ids.Build(), names.Build()], count);
    }

    private List<(int, string)> Rows()
    {
        using var connection = new DuckDBConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT id, name FROM t ORDER BY id";
        using var reader = command.ExecuteReader();
        var rows = new List<(int, string)>();
        while (reader.Read()) rows.Add((reader.GetInt32(0), reader.GetString(1)));
        return rows;
    }

    private long Scalar(string sql)
    {
        using var connection = new DuckDBConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToInt64(command.ExecuteScalar());
    }

    private void Execute(string sql)
    {
        using var connection = new DuckDBConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }
}
