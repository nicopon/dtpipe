using System.Diagnostics;
using AwesomeAssertions;
using DtPipe.Adapters.DuckDB;
using DtPipe.Adapters.Sqlite;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Processors.DuckDB;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters;

/// <summary>
/// A query of an engine that runs in the process stops when the run is cancelled, before its first row as between two,
/// and ends as a cancellation: the engine watches no token, so it has to be interrupted.
/// </summary>
public sealed class CancelledQueryTests : IDisposable
{
    // Each runs for minutes before its first row.
    private const string LongDuck = "SELECT count(*) AS n FROM range(200000000000) t(i) WHERE hash(i) % 7 = 3";
    private const string LongSqlite =
        "SELECT * FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 20000000000) SELECT count(*) AS n FROM c)";

    private static readonly TimeSpan Stops = TimeSpan.FromSeconds(20);

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-cancel-").FullName;

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private string Sqlite => $"Data Source={Path.Combine(_dir, "t.sqlite")}";

    [Theory]
    [InlineData("duck")]
    [InlineData("sqlite")]
    [InlineData("sqlite, its first row read")]
    [InlineData("--sql")]
    public async Task A_Read_Stops(string source)
    {
        await using var created = new SqliteConnection(Sqlite);
        await created.OpenAsync(TestContext.Current.CancellationToken);
        await using IStreamReader reader = source switch
        {
            "duck" => new DuckDataSourceReader("Data Source=:memory:", LongDuck, new DuckDbReaderOptions()),
            "sqlite" => new SqliteReader(Sqlite, LongSqlite),
            "--sql" => new DuckDBSqlProcessor(new MemoryChannelRegistry(), LongDuck, "", "", [], [], NullLogger<DuckDBSqlProcessor>.Instance),
            _ => new SqliteReader(Sqlite, $"SELECT 1 AS n UNION ALL {LongSqlite}"),
        };

        await StopsAsync(async ct =>
        {
            await reader.OpenAsync(ct);
            await foreach (var batch in reader.ReadRecordBatchesAsync(ct)) batch.Dispose();
        });
    }

    [Theory]
    [InlineData("duck")]
    [InlineData("sqlite")]
    public async Task A_Hook_Stops_And_The_Connection_Runs_The_Next_Statement(string target)
    {
        await using IDataWriter writer = target == "duck"
            ? new DuckDbDataWriter($"Data Source={Path.Combine(_dir, "t.duckdb")}", new DuckDbWriterOptions(), NullLogger<DuckDbDataWriter>.Instance, new DuckDbTypeConverter())
            : new SqliteDataWriter(Sqlite, new SqliteWriterOptions(), NullLogger<SqliteDataWriter>.Instance, new SqliteTypeConverter());

        await StopsAsync(async ct => await writer.ExecuteCommandAsync($"CREATE TABLE big AS {(target == "duck" ? LongDuck : LongSqlite)}", ct));

        await writer.ExecuteCommandAsync("CREATE TABLE next AS SELECT 1 AS n", TestContext.Current.CancellationToken);
    }

    // On a thread of the pool: an engine in the process holds the one that calls it.
    private static async Task StopsAsync(Func<CancellationToken, Task> run)
    {
        using var cts = new CancellationTokenSource();
        var running = Task.Run(() => run(cts.Token), TestContext.Current.CancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(500), TestContext.Current.CancellationToken);
        running.IsCompleted.Should().BeFalse("the query must still run when it is cancelled: {0}", running.Exception?.Message);

        await cts.CancelAsync();

        var stopped = async () => await running.WaitAsync(Stops);
        await stopped.Should().ThrowAsync<OperationCanceledException>();
    }
}
