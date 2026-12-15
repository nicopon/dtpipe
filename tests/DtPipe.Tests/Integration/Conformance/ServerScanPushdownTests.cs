using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace DtPipe.Tests.Integration.Conformance;

/// <summary>
/// A bound pushed to a server reads the head of the unbounded read, under its column names: the dialects' bounded
/// text runs here, which the unit half only spells. <c>tests/scripts/validate_type_conformance.sh</c> plays it with
/// the endpoints of the test infrastructure; without them each case is skipped.
/// </summary>
[Collection("console-serial")]
public sealed class ServerScanPushdownTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-server-pushdown-" + Guid.NewGuid().ToString("N"));

    public ServerScanPushdownTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    /// <summary>
    /// Two columns of one name, ordered: the bound follows the query's own ORDER BY. Unordered, T-SQL bounds a
    /// derived table, refuses the duplicate name there, and the reader reads the query as written in its
    /// transaction.
    /// </summary>
    [Theory]
    [InlineData("pg")]
    [InlineData("mysql")]
    [InlineData("mssql")]
    [InlineData("ora")]
    public async Task A_Bounded_Read_Is_The_Head_Of_The_Unbounded_One(string server)
    {
        var endpoint = Endpoint(server);
        const string table = "scan_pushdown_rows";
        var source = Path.Combine(_dir, "rows.arrow");
        WriteIds(source, 5);
        Assert.Equal(0, await RunAsync(["-i", $"arrow:{source}", "-o", endpoint, "-t", table, "--strategy", "Recreate", "--no-stats"]));

        const string ordered = $"SELECT a.v, b.v FROM {table} a JOIN {table} b ON a.v = b.v ORDER BY a.v DESC";
        var unbounded = await ReadCsvAsync(endpoint, ordered, limit: null);
        var bounded = await ReadCsvAsync(endpoint, ordered, limit: 2);
        Assert.Equal(unbounded.Take(3), bounded);

        const string unordered = $"SELECT a.v, b.v FROM {table} a JOIN {table} b ON a.v = b.v";
        var head = await ReadCsvAsync(endpoint, unordered, limit: 2);
        Assert.Equal(unbounded[0], head[0]);
        Assert.Equal(3, head.Length);
    }

    private static void WriteIds(string path, int count)
    {
        var ids = new Int32Array.Builder().AppendRange(Enumerable.Range(1, count)).Build();
        using var batch = new RecordBatch(new Schema([new Field("v", Int32Type.Default, nullable: false)], null), [ids], count);
        using var stream = File.Create(path);
        using var writer = new ArrowFileWriter(stream, batch.Schema);
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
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
