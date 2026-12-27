using System.Runtime.Versioning;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using DtPipe.Tests.Shared;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// A source brick is checked against the contract a binding pinned: the node reads its sample as a sample is read, keeps the contract
/// it produces, and judges it by the structure <c>dtpipe contract diff</c> compares, an equal hash sparing it. An observation reads the
/// contract the brick produces now by a sample run, and says apart a source that fails and one that mode refuses. The binary here answers
/// by its arguments; its diff stands for dtpipe's own rule, which the engine's tests hold.
/// </summary>
public sealed class BrickCheckTests : IDisposable
{
    private const string Orders = """{"input":"csv:orders.csv"}""";
    private readonly string _dir = Directory.CreateTempSubdirectory("brick-check-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private static string Contract(string hash, string type) =>
        $$$"""{"version":1,"hash":"{{{hash}}}","schema":{"fields":[{"name":"n","nullable":false,"type":"{{{type}}}"}]}}""";

    private static readonly string Pinned = Contract("aaaaaaaaaaaaaaaaaaaaaaaa", "int32");
    private static readonly string Widened = Contract("bbbbbbbbbbbbbbbbbbbbbbbb", "int64");
    private static readonly string Narrowed = Contract("cccccccccccccccccccccccc", "string");

    // The contract the brick produces now is what a test puts in now.contract.json; the sample run saves it where its job says.
    [UnsupportedOSPlatform("windows")]
    private DtPipeCommand Binary(string produced)
    {
        File.WriteAllText(Path.Combine(_dir, "now.contract.json"), produced);
        File.WriteAllText(Path.Combine(_dir, "fixture.arrows"), "ARROW-BYTES");
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, """
            #!/bin/sh
            here="$(dirname "$0")"
            echo "$@" >> "$here/calls.log"
            case "$1" in
              --job)
                cp "$2" "$here/job.yaml"
                if [ -f "$here/stderr.txt" ]; then cat "$here/stderr.txt" >&2; exit 1; fi
                target="$(sed -n "s/^ *contract-save: *['\"]\{0,1\}\([^'\"]*\).*/\1/p" "$2")"
                [ -n "$target" ] && cp "$here/now.contract.json" "$target"
                cat "$here/fixture.arrows" ;;
              contract)
                if grep -q '"string"' "$5"; then
                  echo '{"oldHash":"a","newHash":"c","compatible":false,"changes":[{"column":"n","kind":"TypeChanged","breaking":true,"detail":"int32 → string"}]}'; exit 1
                elif grep -q '"nullable":true' "$5"; then
                  echo '{"oldHash":"a","newHash":"e","compatible":false,"changes":[{"column":"n","kind":"NullabilityRelaxed","breaking":true,"detail":"was never null, may now be null"}]}'; exit 1
                elif grep -q '"int32"' "$5"; then
                  echo '{"oldHash":"a","newHash":"d","compatible":true,"changes":[]}'
                elif [ -f "$here/diff.broken" ]; then
                  echo "Unhandled exception: boom" >&2; exit 1
                else
                  echo '{"oldHash":"a","newHash":"b","compatible":true,"changes":[{"column":"n","kind":"TypeWidened","breaking":false,"detail":"int32 → int64, wider"}]}'
                fi ;;
            esac
            """);
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return new DtPipeCommand(path, _dir, new Dictionary<string, string>());
    }

    [UnsupportedOSPlatform("windows")]
    private async Task<BrickHost> HostAsync(string produced)
    {
        var host = new BrickHost("n1", [new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(Orders))], Binary(produced), NullLogger.Instance);
        await host.InspectAsync(TestContext.Current.CancellationToken);
        return host;
    }

    [Fact]
    public async Task A_Sample_Carries_The_Contract_It_Produced_Saved_By_An_Absolute_Path_In_Its_Own_Directory()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Pinned);

        var sample = await host.SampleAsync("orders", 1);

        Assert.Null(sample.Error);
        Assert.Equal(Pinned, sample.Contract);
        var saved = File.ReadAllLines(Path.Combine(_dir, "job.yaml")).Single(l => l.Contains("contract-save:")).Split(':', 2)[1].Trim().Trim('\'', '"');
        Assert.True(Path.IsPathRooted(saved));
        Assert.StartsWith(Path.Combine(_dir, "bricks") + Path.DirectorySeparatorChar, saved);
        // Nothing of the run is left behind.
        Assert.Empty(Directory.GetDirectories(Path.Combine(_dir, "bricks")));
    }

    [Fact]
    public async Task A_Source_Producing_The_Pinned_Schema_Is_The_Same_In_Either_Mode()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Pinned);

        Assert.Equal(SourceVerdicts.Same, (await host.CheckSourceAsync("orders", Pinned, "contract")).Verdict);
        Assert.Equal(SourceVerdicts.Same, (await host.CheckSourceAsync("orders", Pinned, "compatible")).Verdict);
    }

    [Fact]
    public async Task A_Column_That_Widens_Breaks_Contract_And_Passes_Compatible()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Widened);

        var strict = await host.CheckSourceAsync("orders", Pinned, "contract");
        var lenient = await host.CheckSourceAsync("orders", Pinned, "compatible");

        Assert.Equal(SourceVerdicts.Breaking, strict.Verdict);
        Assert.Contains("no longer the pinned one", strict.Report);
        Assert.Equal(SourceVerdicts.Compatible, lenient.Verdict);
        Assert.Contains("int32 → int64", lenient.Report);
    }

    [Fact]
    public async Task The_Pinned_Structure_Under_Another_Hash_Is_The_Same_In_Either_Mode()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Contract("dddddddddddddddddddddddd", "int32"));

        Assert.Equal((SourceVerdicts.Same, ""), Of(await host.CheckSourceAsync("orders", Pinned, "contract")));
        Assert.Equal((SourceVerdicts.Same, ""), Of(await host.CheckSourceAsync("orders", Pinned, "compatible")));

        static (string, string) Of(SourceCheck check) => (check.Verdict, check.Report);
    }

    [Fact]
    public async Task A_Column_That_Changes_Type_Breaks_Compatible_And_Names_The_Change()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Narrowed);

        var verdict = await host.CheckSourceAsync("orders", Pinned, "compatible");

        Assert.Equal(SourceVerdicts.Breaking, verdict.Verdict);
        Assert.Equal("n: int32 → string", verdict.Report);
    }

    [Fact]
    public async Task A_Column_That_May_Now_Be_Null_Is_Named_With_What_Declares_It_Never_Null()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Contract("eeeeeeeeeeeeeeeeeeeeeeee", "int32").Replace("\"nullable\":false", "\"nullable\":true"));

        var verdict = await host.CheckSourceAsync("orders", Pinned, "compatible");

        Assert.Equal(SourceVerdicts.Breaking, verdict.Verdict);
        Assert.StartsWith("n: was never null, may now be null", verdict.Report);
        // The brick's author and the pipeline's can each declare it.
        Assert.Contains("a not-null step, in the brick or in the pipeline", verdict.Report);
    }

    [Fact]
    public async Task An_Observation_Is_The_Contract_Of_A_Sample_Run()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Pinned);

        Assert.Equal(new BrickObservation(Pinned, null), await host.ObserveAsync("orders"));

        Assert.Contains("--dry-run 1", File.ReadAllLines(Path.Combine(_dir, "calls.log")).Single(l => l.StartsWith("--job", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task An_Observation_That_Fails_Says_The_Whole_Cause_And_A_Refused_Sample_Is_No_Failure()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Pinned);
        var console = Path.Combine(_dir, "stderr.txt");

        // What the console leaves of one message: lines wrapped at its width, then the log's own.
        File.WriteAllText(console, "Error: -> InvalidOperationException: The query gives no name to columns 2, 4 of \nits result. A column has to be named: write \n'AS name' after each of them.\n[09:20:11 ERR] The branch failed.\n[09:20:11 ERR] The run failed.\n");
        var failed = await host.ObserveAsync("orders");
        File.WriteAllText(console, "Error: -> InvalidOperationException: Sample mode refuses this pipeline: its \nsource could modify data.\n");
        var refused = await host.ObserveAsync("orders");

        Assert.Equal(new BrickObservation(null, "The query gives no name to columns 2, 4 of its result. A column has to be named: write 'AS name' after each of them."), failed);
        Assert.Equal(new BrickObservation(null, null, "Sample mode refuses this pipeline: its source could modify data."), refused);
    }

    [Fact]
    public async Task A_Comparison_That_Answers_Nothing_Readable_Is_Unread_Never_Breaking()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Widened);
        File.WriteAllText(Path.Combine(_dir, "diff.broken"), "");

        var verdict = await host.CheckSourceAsync("orders", Pinned, "compatible");

        Assert.Equal(SourceVerdicts.Unread, verdict.Verdict);
    }

    [Fact]
    public async Task A_Brick_That_Is_Unknown_Or_A_Mode_That_Is_Not_Checked_Is_Unread()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(Pinned);

        Assert.Equal(SourceVerdicts.Unread, (await host.CheckSourceAsync("nothing", Pinned, "contract")).Verdict);
        Assert.Equal(SourceVerdicts.Unread, (await host.CheckSourceAsync("orders", Pinned, "tolerant")).Verdict);
        Assert.Equal(SourceVerdicts.Unread, (await host.CheckSourceAsync("orders", "not json", "contract")).Verdict);
    }
}
