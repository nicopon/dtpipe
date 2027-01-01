using Apache.Arrow;
using AwesomeAssertions;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.MySql;
using DtPipe.Adapters.Oracle;
using DtPipe.Adapters.PostgreSQL;
using DtPipe.Adapters.SqlServer;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Oracle.ManagedDataAccess.Client;
using Xunit;

namespace DtPipe.Tests.Integration.Conformance;

/// <summary>
/// A statement a server still runs stops when the run is cancelled, and ends as a cancellation: a fault in the driver's
/// words ends the run with exit 1. It stops at the limit of <c>--query-timeout</c> too, which is such a fault.
/// <c>tests/scripts/validate_type_conformance.sh</c> plays it with the endpoints of the test infrastructure; without them
/// each case is skipped.
/// </summary>
[Collection("console-serial")]
public sealed class ServerCancellationTests
{
    // Rows enough to fill the packets of the driver, then one that takes hours: the last row sent stops in the middle of a
    // cell, which the driver waits for synchronously.
    private static string RowsThenNone(string server) => server switch
    {
        "pg" => "SELECT i::bigint AS n FROM generate_series(1, 50000) i UNION ALL SELECT count(*) FROM generate_series(1, 200000) a, generate_series(1, 2000000) b WHERE (a + b) % 7 = 3",
        "mysql" => "SELECT CAST(ORDINAL_POSITION AS SIGNED) AS n FROM information_schema.columns UNION ALL SELECT COUNT(*) FROM information_schema.columns a, information_schema.columns b, information_schema.columns c WHERE CRC32(CONCAT(a.COLUMN_NAME, b.COLUMN_NAME, c.COLUMN_NAME)) % 7 = 3",
        "mssql" => "SELECT CAST(object_id AS bigint) AS n FROM sys.all_columns UNION ALL SELECT COUNT_BIG(*) FROM sys.all_columns a CROSS JOIN sys.all_columns b CROSS JOIN sys.all_columns c WHERE CHECKSUM(a.name, b.name, c.name) % 7 = 3",
        "ora" => "SELECT object_id AS n FROM all_objects UNION ALL SELECT COUNT(*) FROM all_objects a, all_objects b, all_objects c WHERE ORA_HASH(a.object_name || b.object_name || c.object_name, 7) = 3",
        _ => throw new ArgumentOutOfRangeException(nameof(server)),
    };

    [Theory]
    [InlineData("pg")]
    [InlineData("mysql")]
    [InlineData("mssql")]
    [InlineData("ora")]
    public async Task A_Read_That_Waits_For_Its_Next_Row_Stops(string server)
    {
        var connection = Connection(server);
        var query = RowsThenNone(server);
        await using IStreamReader reader = server switch
        {
            "pg" => new PostgreSqlReader(connection, query),
            "mysql" => new MySqlReader(connection, query),
            "mssql" => new SqlServerReader(connection, query, new SqlServerReaderOptions()),
            _ => new OracleReader(connection, query, new OracleReaderOptions()),
        };

        await StopsAsync(async ct =>
        {
            await reader.OpenAsync(ct);
            await foreach (var batch in reader.ReadRecordBatchesAsync(ct)) batch.Dispose();
        });
    }

    [Theory]
    [InlineData("pg")]
    [InlineData("mysql")]
    [InlineData("mssql")]
    [InlineData("ora")]
    public async Task A_Read_That_Waits_Past_Its_Limit_Ends(string server)
    {
        IProviderDescriptor<IStreamReader> descriptor = server switch
        {
            "pg" => new PostgreSqlReaderDescriptor(),
            "mysql" => new MySqlReaderDescriptor(),
            "mssql" => new SqlServerReaderDescriptor(),
            _ => new OracleReaderDescriptor(),
        };
        var options = (QueryableReaderOptions)Activator.CreateInstance(descriptor.OptionsType)!;
        // ODP.NET bounds the wait for the first row alone.
        options.Query = server == "ora" ? RowsThenNone(server).Split("UNION ALL ")[1] : RowsThenNone(server);
        options.QueryTimeout = 2;
        await using var reader = descriptor.Create(Connection(server), options, new ServiceCollection().BuildServiceProvider());

        var read = async () =>
        {
            await reader.OpenAsync(TestContext.Current.CancellationToken);
            await foreach (var batch in reader.ReadRecordBatchesAsync(TestContext.Current.CancellationToken)) batch.Dispose();
        };

        var ended = await read.Should().ThrowAsync<Exception>().WaitAsync(TimeSpan.FromSeconds(40));
        ended.Which.Should().NotBeAssignableTo<OperationCanceledException>();
    }

    // PostgreSQL sees that a connection is cut when it writes into it: a query no run waits for would hold a backend to its end.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_Query_Of_PostgreSql_That_The_Run_Leaves_Stops_On_The_Server(bool afterItsFirstRows, bool cancelled)
    {
        var mark = $"left_{Guid.NewGuid():N}";
        var silent = $"SELECT count(*) AS {mark} FROM generate_series(1, 200000) a, generate_series(1, 2000000) b WHERE (a + b) % 7 = 3";
        var query = afterItsFirstRows ? $"SELECT i::bigint AS {mark} FROM generate_series(1, 50000) i UNION ALL {silent}" : silent;

        using var stop = new CancellationTokenSource();
        await using (var reader = new PostgreSqlReader(Connection("pg"), query, timeout: cancelled ? 0 : 2))
        {
            if (cancelled) stop.CancelAfter(TimeSpan.FromSeconds(2));
            var read = async () =>
            {
                await reader.OpenAsync(stop.Token);
                await foreach (var batch in reader.ReadRecordBatchesAsync(stop.Token)) batch.Dispose();
            };
            await read.Should().ThrowAsync<Exception>().WaitAsync(TimeSpan.FromSeconds(20));
        }

        await using var watch = new NpgsqlConnection(Connection("pg"));
        await watch.OpenAsync(TestContext.Current.CancellationToken);
        await using var count = new NpgsqlCommand($"SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE 'COPY%{mark}%'", watch);
        var running = 1L;
        for (var attempt = 0; attempt < 20 && running > 0; attempt++)
        {
            await Task.Delay(100, TestContext.Current.CancellationToken);
            running = (long)(await count.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
        }
        running.Should().Be(0, "the server must not run a query the run has left");
    }

    // The driver may lose its place in an answer that ends on an error, and the next query of that connection fails on what is left.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Connection_Of_PostgreSql_Whose_Read_Did_Not_End_Serves_No_Other(bool cancelled)
    {
        // A pool of its own: a connection another test left would be served first.
        var connection = $"{Connection("pg")};Application Name=left_{Guid.NewGuid():N}";
        var rows = "SELECT pg_backend_pid() AS n FROM generate_series(1, 50000) i";
        var query = cancelled
            ? $"{rows} UNION ALL SELECT count(*)::int FROM generate_series(1, 200000) a, generate_series(1, 2000000) b WHERE (a + b) % 7 = 3"
            : $"{rows} WHERE 1 / (50000 - i) >= 0";

        var left = new List<int>();
        using var stop = new CancellationTokenSource();
        await using (var reader = new PostgreSqlReader(connection, query) { BatchSize = 1000 })
        {
            if (cancelled) stop.CancelAfter(TimeSpan.FromSeconds(1));
            var read = async () => await ReadProcessesAsync(reader, left, stop.Token);
            await read.Should().ThrowAsync<Exception>().WaitAsync(TimeSpan.FromSeconds(20));
        }

        var served = new List<int>();
        for (var i = 0; i < 3; i++)
        {
            await using var next = new PostgreSqlReader(connection, "SELECT pg_backend_pid() AS n");
            await ReadProcessesAsync(next, served, TestContext.Current.CancellationToken);
        }
        left.Should().NotBeEmpty();
        served.Should().HaveCount(3).And.NotContain(left[0]);
    }

    private static async Task ReadProcessesAsync(PostgreSqlReader reader, List<int> processes, CancellationToken ct)
    {
        await reader.OpenAsync(ct);
        await foreach (var batch in reader.ReadRecordBatchesAsync(ct))
        {
            processes.Add(((Int32Array)batch.Column(0)).GetValue(0)!.Value);
            batch.Dispose();
        }
    }

    [Fact]
    public async Task A_Hook_Of_SqlServer_Stops()
    {
        await using var writer = new SqlServerDataWriter(Connection("mssql"), new SqlServerWriterOptions(), NullLogger<SqlServerDataWriter>.Instance, new SqlServerTypeConverter());

        await StopsAsync(async ct => await writer.ExecuteCommandAsync("WAITFOR DELAY '00:05:00'", ct));
    }

    // Its bind of a whole batch is one statement, whose fault the writer explains: a cancellation is not such a fault.
    [Fact]
    public async Task An_Insert_Of_Oracle_Stops()
    {
        const string table = "CANCELLED_INSERT";
        var connection = Connection("ora");
        PipeColumnInfo[] columns = [new("N", typeof(int), false)];
        await using var other = new OracleConnection(connection);
        await other.OpenAsync(TestContext.Current.CancellationToken);
        await ExecuteAsync(other, $"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {table}'; EXCEPTION WHEN OTHERS THEN NULL; END;");
        await ExecuteAsync(other, $"CREATE TABLE {table} (N NUMBER(10))");
        await ExecuteAsync(other, $"""
            CREATE TRIGGER {table}_SLOW BEFORE INSERT ON {table} DECLARE c NUMBER; BEGIN
            SELECT COUNT(*) INTO c FROM all_objects a, all_objects b, all_objects d WHERE ORA_HASH(a.object_name || b.object_name || d.object_name, 7) = 3; END;
            """);

        var options = new OracleWriterOptions { Table = table, Strategy = OracleWriteStrategy.Append };
        await using (var writer = new OracleDataWriter(connection, options, NullLogger<OracleDataWriter>.Instance, new OracleTypeConverter()))
        {
            await writer.InitializeAsync(columns, TestContext.Current.CancellationToken);
            await StopsAsync(async ct => await writer.WriteRecordBatchAsync(
                new RecordBatch(ArrowSchemaFactory.Create(columns), [new Int32Array.Builder().Append(1).Build()], 1), ct));
        }
        await ExecuteAsync(other, $"DROP TABLE {table}");
    }

    private static async Task ExecuteAsync(OracleConnection connection, string sql)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task StopsAsync(Func<CancellationToken, Task> run)
    {
        using var cts = new CancellationTokenSource();
        var running = Task.Run(() => run(cts.Token), TestContext.Current.CancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        running.IsCompleted.Should().BeFalse("the statement must still run when it is cancelled: {0}", running.Exception?.Message);

        await cts.CancelAsync();

        var stopped = async () => await running.WaitAsync(TimeSpan.FromSeconds(20));
        await stopped.Should().ThrowAsync<OperationCanceledException>();
    }

    private static string Connection(string server)
    {
        var endpoint = Environment.GetEnvironmentVariable("DTPIPE_CONFORMANCE_" + server.ToUpperInvariant());
        if (string.IsNullOrEmpty(endpoint)) Assert.Skip("Played by validate_type_conformance.sh.");
        return endpoint[(endpoint.IndexOf(':') + 1)..];
    }
}
