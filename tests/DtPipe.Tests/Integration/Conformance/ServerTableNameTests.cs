using Xunit;

namespace DtPipe.Tests.Integration.Conformance;

/// <summary>
/// A server writer reaches the table its <c>--table</c> says or refuses the name, before it writes and in a sample too: a name
/// of another database is never the literal name of a table of the connection's own. <c>validate_type_conformance.sh</c> plays
/// it; <c>QualifiedTableNameTests</c> holds the rule in the process.
/// </summary>
[Collection("console-serial")]
public sealed class ServerTableNameTests : IDisposable
{
    private const string Table = "TABLE_NAME_ROWS";

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-server-names-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("pg", "postgres.public.", "SELECT count(*) AS n FROM information_schema.tables WHERE upper(table_name) LIKE '%.TABLE_NAME_ROWS'")]
    [InlineData("mssql", "tempdb.dbo.", "SELECT count(*) AS n FROM sys.tables WHERE upper(name) LIKE '%.TABLE_NAME_ROWS'")]
    [InlineData("mysql", "a.b.", "SELECT count(*) AS n FROM information_schema.tables WHERE upper(table_name) LIKE '%.TABLE_NAME_ROWS'")]
    [InlineData("ora", "A.B.", "SELECT count(*) AS n FROM user_tables WHERE upper(table_name) LIKE '%.TABLE_NAME_ROWS'")]
    public async Task A_Name_Outside_The_Connection_Is_Refused_And_Creates_Nothing(string server, string elsewhere, string literals)
    {
        var endpoint = Endpoint(server);

        foreach (var strategy in new[] { "Append", "Recreate" })
        {
            Assert.Equal(1, await RunAsync(["-i", "generate:2", "-o", endpoint, "-t", elsewhere + Table, "--strategy", strategy, "--dry-run", "1", "--no-stats"]));
            Assert.Equal(1, await RunAsync(["-i", "generate:2", "-o", endpoint, "-t", elsewhere + Table, "--strategy", strategy, "--no-stats"]));
        }

        Assert.Equal("0", await ReadAsync(endpoint, literals));
    }

    [Theory]
    [InlineData("pg", "SELECT current_database() || '.public.' AS q")]
    [InlineData("mssql", "SELECT DB_NAME() + '.dbo.' AS q")]
    [InlineData("mysql", "SELECT concat(DATABASE(), '.') AS q")]
    [InlineData("ora", "SELECT USER || '.' AS q FROM dual")]
    public async Task A_Name_Qualified_By_Its_Own_Connection_Reaches_The_Same_Table(string server, string qualifier)
    {
        var endpoint = Endpoint(server);
        var name = await ReadAsync(endpoint, qualifier) + Table;

        // Recreate finds no table the first time and drops it the second.
        foreach (var rows in new[] { 2, 3 })
        {
            Assert.Equal(0, await RunAsync(["-i", $"generate:{rows}", "-o", endpoint, "-t", name, "--strategy", "Recreate", "--no-stats"]));
            Assert.Equal(rows.ToString(), await ReadAsync(endpoint, $"SELECT count(*) AS n FROM {name}"));
        }

        Assert.Equal(0, await RunAsync(["-i", "generate:1", "-o", endpoint, "-t", name, "--strategy", "Append", "--no-stats"]));
        Assert.Equal("4", await ReadAsync(endpoint, $"SELECT count(*) AS n FROM {name}"));

        Assert.Equal(0, await RunAsync(["-i", "generate:1", "-o", endpoint, "-t", name, "--strategy", "Recreate", "--post-exec", $"DROP TABLE {name}", "--no-stats"]));
    }

    private async Task<string> ReadAsync(string endpoint, string query)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".csv");
        Assert.Equal(0, await RunAsync(["-i", endpoint, "-q", query, "-o", $"csv:{target}", "--no-stats"]));
        return File.ReadAllLines(target)[1];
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
