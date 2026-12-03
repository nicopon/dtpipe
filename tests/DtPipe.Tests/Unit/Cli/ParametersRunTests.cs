using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// A job file's parameters at a run: <c>--params</c> gives the values, a default answers otherwise, and a value that is missing,
/// refused, given for no declared name or declared two ways stops the run before it reads, writes or creates anything.
/// </summary>
[Collection("console-serial")]
public sealed class ParametersRunTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-params-" + Guid.NewGuid().ToString("N"));

    public ParametersRunTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private string Job(string declaration)
    {
        var job = Path.Combine(_dir, "job.yaml");
        File.WriteAllText(job, $$$"""
            landing:
              input: generate:3
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], {{{declaration}}} }
            """);
        return job;
    }

    private async Task<(int Code, string Error)> RunAsync(params string[] args)
    {
        var original = Console.Error;
        var captured = new StringWriter();
        Console.SetError(captured);
        try { return (await Program.Main([.. args, "--no-stats"]), captured.ToString()); }
        finally { Console.SetError(original); }
    }

    private string[] Written => Directory.GetFiles(_dir, "out-*").Select(Path.GetFileName).Order().ToArray()!;

    [Fact]
    public async Task A_Given_Value_And_A_Default_Name_The_File_The_Run_Writes()
    {
        var job = Job("default: EU");

        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=US")).Code);
        Assert.Equal(0, (await RunAsync("--job", job)).Code);

        Assert.Equal(["out-EU.csv", "out-US.csv"], Written);
    }

    [Fact]
    public async Task A_Parameter_Without_A_Value_Stops_The_Run_By_Name_And_Creates_Nothing()
    {
        var (code, error) = await RunAsync("--job", Job(""));

        Assert.Equal(1, code);
        Assert.Contains("the value of 'region' is missing", error);
        Assert.Contains("--params name=VALUE", error);
        Assert.DoesNotContain("${{", string.Join(' ', Directory.GetFileSystemEntries(_dir).Select(Path.GetFileName)));
        Assert.Empty(Written);
    }

    [Fact]
    public async Task A_Value_Outside_Its_Type_Or_Given_For_No_Declared_Name_Stops_The_Run()
    {
        var job = Job("default: EU");

        var (refused, refusal) = await RunAsync("--job", job, "--params", "region=APAC");
        var (unknown, unknownName) = await RunAsync("--job", job, "--params", "region=US,country=FR");
        var (bare, bareRefusal) = await RunAsync("-i", "generate:3", "-o", "csv:" + Path.Combine(_dir, "out-x.csv"), "--params", "region=US");

        Assert.Equal([1, 1, 1], [refused, unknown, bare]);
        Assert.Contains("none of EU, US", refusal);
        Assert.Contains("the job declares no parameter 'country' (it declares region)", unknownName);
        Assert.Contains("a command line declares none", bareRefusal);
        Assert.Empty(Written);
    }

    [Fact]
    public async Task A_Cursor_Kept_Under_One_Value_Is_Refused_To_Another_Until_A_Start_Is_Given()
    {
        var job = Path.Combine(_dir, "cursor.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM range(5) t(id) WHERE id > ${{cursor://{{{state}}}|-1}}
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              cursor: id
              state: {{{state}}}
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        // The default and the same value given are one value.
        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=EU")).Code);
        var (refused, refusal) = await RunAsync("--job", job, "--params", "region=US");

        Assert.Equal(1, refused);
        Assert.Contains("kept with region=EU, and this run takes region=US", refusal);
        Assert.Equal(["out-EU.csv"], Written);

        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=US", "--cursor-from", "0")).Code);
        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=US")).Code);
        Assert.Equal(["out-EU.csv", "out-US.csv"], Written);
    }

    [Fact]
    public async Task Two_Branches_That_Declare_A_Name_Differently_Are_Refused_Naming_Both()
    {
        var job = Path.Combine(_dir, "two.yaml");
        File.WriteAllText(job, $$$"""
            a:
              input: generate:1
              output: csv:{{{_dir}}}/out-${{param://region}}-a.csv
              parameters:
                region: { type: enum, values: [EU], default: EU }
            b:
              input: generate:1
              output: csv:{{{_dir}}}/out-${{param://region}}-b.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        var (code, error) = await RunAsync("--job", job);

        Assert.Equal(1, code);
        Assert.Contains("'a'", error);
        Assert.Contains("'b'", error);
        Assert.Empty(Written);
    }
}
