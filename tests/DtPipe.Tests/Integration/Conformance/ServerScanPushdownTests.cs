using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.MySql;
using DtPipe.Adapters.Oracle;
using DtPipe.Adapters.PostgreSQL;
using DtPipe.Adapters.SqlServer;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Integration.Conformance;

/// <summary>
/// A bound pushed to a server reads the head of the unbounded read, under its column names, and the server runs
/// the text its dialect writes: the unit half only spells that text. <c>tests/scripts/validate_type_conformance.sh</c>
/// plays it with the endpoints of the test infrastructure; without them each case is skipped.
/// </summary>
[Collection("console-serial")]
public sealed class ServerScanPushdownTests : IDisposable
{
    private const string Table = "scan_pushdown_rows";

    // Two columns of one name. Ordered, the bound follows the query's own ORDER BY. Unordered, T-SQL bounds a
    // derived table and refuses the duplicate name there, so the reader reads the query as written.
    private const string Ordered = $"SELECT a.v, b.v FROM {Table} a JOIN {Table} b ON a.v = b.v ORDER BY a.v DESC";
    private const string Unordered = $"SELECT a.v, b.v FROM {Table} a JOIN {Table} b ON a.v = b.v";

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-server-pushdown-" + Guid.NewGuid().ToString("N"));

    public ServerScanPushdownTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("pg")]
    [InlineData("mysql")]
    [InlineData("mssql")]
    [InlineData("ora")]
    public async Task A_Bounded_Read_Is_The_Head_Of_The_Unbounded_One(string server)
    {
        var endpoint = Endpoint(server);
        await CreateTableAsync(endpoint);

        var unbounded = await ReadCsvAsync(endpoint, Ordered, limit: null);
        var bounded = await ReadCsvAsync(endpoint, Ordered, limit: 2);
        Assert.Equal(unbounded.Take(3), bounded);

        var head = await ReadCsvAsync(endpoint, Unordered, limit: 2);
        Assert.Equal(unbounded[0], head[0]);
        Assert.Equal(3, head.Length);
    }

    [Theory]
    [InlineData("pg")]
    [InlineData("mysql")]
    [InlineData("mssql")]
    [InlineData("ora")]
    public async Task A_Server_Runs_The_Bounded_Text_Its_Dialect_Writes(string server)
    {
        var endpoint = Endpoint(server);
        await CreateTableAsync(endpoint);
        var connection = endpoint[(endpoint.IndexOf(':') + 1)..];
        var (descriptor, options) = Reader(server);
        var services = new ServiceCollection().BuildServiceProvider();

        foreach (var (query, refusedBy) in new[] { (Ordered, (string?)null), (Unordered, "mssql") })
        {
            options.Query = query;
            var bounded = descriptor.Dialect!.TryApplyPushdown(new SourceQuerySpec(query), new ScanPushdown(2));
            Assert.NotNull(bounded);

            var reader = (IColumnarStreamReader)descriptor.Create(connection, options, new SourceStatement(query, bounded), services);
            var rows = 0;
            await using (reader)
            {
                await reader.OpenAsync();
                await foreach (var batch in reader.ReadRecordBatchesAsync())
                {
                    using (batch) rows += batch.Length;
                }
            }

            var refused = server == refusedBy;
            Assert.Equal(refused ? query : bounded, Accepted(reader));
            Assert.Equal(refused ? 5 : 2, rows);
        }
    }

    private static (IStatementReaderDescriptor Descriptor, IQueryAwareOptions Options) Reader(string server) => server switch
    {
        "pg" => (new PostgreSqlReaderDescriptor(), new PostgreSqlReaderOptions()),
        "mysql" => (new MySqlReaderDescriptor(), new MySqlReaderOptions()),
        "mssql" => (new SqlServerReaderDescriptor(), new SqlServerReaderOptions()),
        "ora" => (new OracleReaderDescriptor(), new OracleReaderOptions()),
        _ => throw new ArgumentOutOfRangeException(nameof(server)),
    };

    private static string Accepted(IStreamReader reader) => reader switch
    {
        AdoColumnarReader ado => ado.AcceptedStatement,
        PostgreSqlReader pg => pg.AcceptedStatement,
        _ => throw new ArgumentException(reader.GetType().Name),
    };

    private async Task CreateTableAsync(string endpoint)
    {
        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
        var ids = new Int32Array.Builder().AppendRange(Enumerable.Range(1, 5)).Build();
        using (var batch = new RecordBatch(new Schema([new Field("v", Int32Type.Default, nullable: false)], null), [ids], 5))
        using (var stream = File.Create(source))
        using (var writer = new ArrowFileWriter(stream, batch.Schema))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        Assert.Equal(0, await RunAsync(["-i", $"arrow:{source}", "-o", endpoint, "-t", Table, "--strategy", "Recreate", "--no-stats"]));
    }

    private async Task<string[]> ReadCsvAsync(string endpoint, string query, int? limit)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".csv");
        string[] bound = limit is { } n ? ["--limit", n.ToString()] : [];
        Assert.Equal(0, await RunAsync(["-i", endpoint, "-q", query, .. bound, "-o", $"csv:{target}", "--no-stats"]));
        return File.ReadAllLines(target);
    }

    private static string Endpoint(string server)
    {
        var endpoint = Environment.GetEnvironmentVariable("DTPIPE_CONFORMANCE_" + server.ToUpperInvariant());
        if (string.IsNullOrEmpty(endpoint)) Assert.Skip("Played by validate_type_conformance.sh.");
        return endpoint;
    }

    private static async Task<int> RunAsync(string[] args)
    {
        var (exit, _) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(args));
        return exit;
    }
}
