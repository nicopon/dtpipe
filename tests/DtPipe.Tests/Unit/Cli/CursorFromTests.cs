using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// <c>--cursor-from</c> is a value of the run it is given to: every <c>${{cursor://…}}</c> of that run resolves to it,
/// a job read by <c>--job</c> included, and the next run without it reads the default again.
/// </summary>
public sealed class CursorFromTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-cursor-from-" + Guid.NewGuid().ToString("N"));

    public CursorFromTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task A_Job_File_Starts_From_The_Value_Given_For_Its_Run()
    {
        var db = Path.Combine(_dir, "shop.db");
        var output = Path.Combine(_dir, "orders.csv");
        var job = Path.Combine(_dir, "fragment.yaml");
        Assert.Equal(0, await Program.Main(["-i", "generate:7", "--rename", "GenerateIndex:OrderId",
            "-o", $"sqlite:{db}", "--table", "orders", "--no-stats"]));
        File.WriteAllText(job, $$$"""
            orders:
              input: sqlite:{{{db}}}
              output: csv:{{{output}}}
              provider-options:
                sqlite:
                  query: SELECT * FROM orders WHERE OrderId > ${{cursor://|-1}} ORDER BY OrderId
            """);

        Assert.Equal(0, await Program.Main(["--job", job, "--cursor-from", "4", "--no-stats"]));
        Assert.Equal(2, File.ReadAllLines(output).Length - 1);

        Assert.Equal(0, await Program.Main(["--job", job, "--no-stats"]));
        Assert.Equal(7, File.ReadAllLines(output).Length - 1);
    }

    /// <summary>A first run that is given no start writes nothing, and says how to give one; the file it keeps afterwards is enough for the next.</summary>
    [Fact]
    public async Task A_First_Run_With_Nowhere_To_Start_From_Is_Refused()
    {
        var (db, state, output) = (Path.Combine(_dir, "shop.db"), Path.Combine(_dir, "state.json"), Path.Combine(_dir, "out.csv"));
        Assert.Equal(0, await Program.Main(["-i", "generate:5", "-o", $"sqlite:{db}", "--table", "orders", "--no-stats"]));
        string[] run =
        [
            "-i", $"sqlite:{db}", "--query", $"SELECT * FROM orders WHERE GenerateIndex > '${{{{cursor://{state}}}}}'",
            "--cursor", "GenerateIndex", "--state", state, "-o", $"csv:{output}", "--no-stats",
        ];

        Assert.Equal(1, await Program.Main(run));
        Assert.False(File.Exists(output));

        Assert.Equal(0, await Program.Main([.. run, "--cursor-from", "1"]));
        Assert.True(File.Exists(state));
        Assert.Equal(0, await Program.Main(run));
    }

    [Fact]
    public async Task A_Start_Given_Under_A_Key_Writes_The_Entry_Of_That_Key_Alone()
    {
        var state = Path.Combine(_dir, "state.json");
        var job = Path.Combine(_dir, "regional.yaml");
        File.WriteAllText(job, $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU'), (6, 'US')) t(id, region) WHERE region = '${{param://region}}' AND id > ${{cursor://{{{state}}}|-1}}
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              cursor: id
              state: {{{state}}}
              parameters:
                region: { type: enum, values: [EU, US], default: EU, cursor: per-value }
            """);

        Assert.Equal(0, await Program.Main(["--job", job, "--params", "region=US", "--no-stats"]));
        Assert.Equal(0, await Program.Main(["--job", job, "--params", "region=EU", "--no-stats"]));
        Assert.Equal(0, await Program.Main(["--job", job, "--params", "region=US", "--cursor-from", "3", "--no-stats"]));

        // The run started from the value given, wrote its own entry last and left the entry of EU as it was.
        Assert.Equal(2, File.ReadAllLines(Path.Combine(_dir, "out-US.csv")).Length - 1);
        Assert.Equal(
            ["region=US:6", "region=EU:5"],
            DtPipe.Adapters.Shared.Cursor.CursorStateStore.Entries(state).Select(e => $"{DtPipe.Jobs.ParameterSets.Show(e.Key)}:{e.Cursor.Value}"));
    }
}
