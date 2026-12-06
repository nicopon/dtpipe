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

    /// <summary>
    /// A branch that keeps a cursor and filters by <c>region</c>, declared with <paramref name="marker"/> and beside it
    /// <paramref name="beside"/>; the query reads the cursor of <c>state.json</c>.
    /// </summary>
    private string RegionalJob(string marker, string beside = "")
    {
        var job = Path.Combine(_dir, "regional.yaml");
        File.WriteAllText(job, $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE region = '${{param://region}}' AND id > ${{cursor://{{{State}}}|-1}}
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              cursor: id
              state: {{{State}}}
              parameters:
                region: { type: enum, values: [EU, US], default: EU{{{marker}}} }
            {{{beside}}}
            """);
        return job;
    }

    private string State => Path.Combine(_dir, "state.json");

    private int Rows(string file) => File.ReadAllLines(Path.Combine(_dir, file)).Length - 1;

    private string? Kept(string? region) =>
        DtPipe.Adapters.Shared.Cursor.CursorStateStore.Read(State, region is null ? null : new Dictionary<string, string> { ["region"] = region })?.Value;

    [Fact]
    public async Task A_Cursor_Kept_Per_Value_Starts_Each_Value_From_Its_Own_Entry_In_One_File()
    {
        var job = RegionalJob(", cursor: per-value");

        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=EU")).Code);
        var (us, error) = await RunAsync("--job", job, "--params", "region=US");
        Assert.True(us == 0, error);
        // US started from the default, not from where EU stood.
        Assert.Equal(2, Rows("out-US.csv"));
        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=EU")).Code);

        // EU started from its own 5 and found nothing past it.
        Assert.Equal(0, Rows("out-EU.csv"));
        Assert.Equal(("5", "4"), (Kept("EU"), Kept("US")));
        Assert.Equal(2, DtPipe.Adapters.Shared.Cursor.CursorStateStore.Entries(State).Count);
        Assert.Equal(["state.json"], Directory.GetFiles(_dir, "*.json").Select(Path.GetFileName));
    }

    [Fact]
    public async Task A_Run_Without_A_Value_And_One_That_Gives_The_Default_Share_An_Entry()
    {
        var job = RegionalJob(", cursor: per-value");

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        Assert.Equal(3, Rows("out-EU.csv"));
        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=EU")).Code);

        Assert.Equal(0, Rows("out-EU.csv"));
        var entry = Assert.Single(DtPipe.Adapters.Shared.Cursor.CursorStateStore.Entries(State));
        Assert.Equal("region=EU", DtPipe.Jobs.ParameterSets.Show(entry.Key));
    }

    [Fact]
    public async Task A_Shared_Value_That_Changes_Never_Refuses_A_Cursor_Nor_Is_Kept()
    {
        var job = RegionalJob("", """
              batch: { type: integer, default: 0, cursor: shared }
            """.Replace("  batch", "    batch"));
        File.WriteAllText(job, File.ReadAllText(job).Replace("out-${{param://region}}.csv", "out-${{param://region}}-${{param://batch}}.csv"));

        Assert.Equal(0, (await RunAsync("--job", job, "--params", "batch=1")).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "batch=2");

        Assert.True(code == 0, error);
        Assert.Equal(["out-EU-1.csv", "out-EU-2.csv"], Written);
        Assert.Equal("region=EU", DtPipe.Jobs.ParameterSets.Show(DtPipe.Adapters.Shared.Cursor.CursorStateStore.ReadParameters(State)));
    }

    [Fact]
    public async Task A_Value_With_No_Marker_Beside_One_That_Keys_The_Cursor_Still_Refuses_It_When_It_Changes()
    {
        var job = RegionalJob(", cursor: per-value", """
              since: { type: date, default: 2026-01-01 }
            """.Replace("  since", "    since"));
        File.WriteAllText(job, File.ReadAllText(job).Replace("WHERE region", "WHERE '${{param://since}}' <> '' AND region"));

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (refused, refusal) = await RunAsync("--job", job, "--params", "since=2026-02-01");
        // Another key of the same parameters has no entry yet: it starts from the default.
        var (us, error) = await RunAsync("--job", job, "--params", "region=US,since=2026-02-01");

        Assert.Equal(1, refused);
        Assert.Contains($"The cursor of '{State}' for region=EU was kept with since=2026-01-01, and this run takes since=2026-02-01", refusal);
        Assert.True(us == 0, error);
        Assert.Equal("since=2026-01-01", DtPipe.Jobs.ParameterSets.Show(DtPipe.Adapters.Shared.Cursor.CursorStateStore.ReadParameters(State, new Dictionary<string, string> { ["region"] = "EU" })));
    }

    [Fact]
    public async Task A_File_Kept_Before_The_Marker_Refuses_A_Key_With_No_Entry_Until_A_Start_Is_Given_For_It()
    {
        Keep(State, "2", new Dictionary<string, string> { ["region"] = "EU" });
        var job = RegionalJob(", cursor: per-value");

        var (refused, refusal) = await RunAsync("--job", job);
        Assert.Equal(1, refused);
        Assert.Contains($"The cursor of '{State}' has no entry for region=EU, the key of this run, and keeps one of the empty key", refusal);
        Assert.Contains("--cursor-from VALUE", refusal);
        Assert.Empty(Written);

        Assert.Equal(0, (await RunAsync("--job", job, "--cursor-from", "2")).Code);
        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=EU")).Code);
        var (us, _) = await RunAsync("--job", job, "--params", "region=US");

        // The start given wrote the entry of its run's key and left the other where it was.
        Assert.Equal(("5", "2"), (Kept("EU"), Kept(null)));
        Assert.Equal(1, us);
    }

    [Fact]
    public async Task A_File_Kept_Per_Value_Refuses_The_Empty_Key_Once_The_Marker_Is_Removed()
    {
        var job = RegionalJob(", cursor: per-value");
        Assert.Equal(0, (await RunAsync("--job", job)).Code);

        var (refused, refusal) = await RunAsync("--job", RegionalJob(""));

        Assert.Equal(1, refused);
        Assert.Contains($"The cursor of '{State}' has no entry of the empty key, the key of this run, and keeps one for region=EU", refusal);
    }

    [Fact]
    public async Task A_Value_Another_Branch_Takes_Never_Refuses_A_Cursor()
    {
        var job = Path.Combine(_dir, "beside.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM range(5) t(id) WHERE id > ${{cursor://{{{state}}}|-1}}
              output: csv:{{{_dir}}}/load.csv
              cursor: id
              state: {{{state}}}
            landing:
              input: generate:1
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        Assert.True(code == 0, error);
        Assert.Equal(["out-EU.csv", "out-US.csv"], Written);
    }

    [Fact]
    public async Task A_Value_The_Branch_That_Filters_Takes_Refuses_The_Cursor_The_Branch_Below_Keeps()
    {
        var job = Path.Combine(_dir, "split.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            orders:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE region = '${{param://region}}' AND id > ${{cursor://{{{state}}}|-1}}
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            load:
              from: orders
              output: csv:{{{_dir}}}/out-load.csv
              cursor: id
              state: {{{state}}}
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, _) = await RunAsync("--job", job, "--params", "region=US");

        Assert.Equal(1, code);
    }

    [Fact]
    public async Task A_Value_Two_Branches_Above_The_Cursor_Takes_Refuses_It_Through_The_Branch_That_Carries_The_Token()
    {
        var job = Path.Combine(_dir, "chain.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            orders:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE region = '${{param://region}}'
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            fresh:
              from: orders
              provider-options:
                sql:
                  query: SELECT * FROM orders WHERE id > ${{cursor://{{{state}}}|-1}}
            load:
              from: fresh
              output: csv:{{{_dir}}}/out-load.csv
              cursor: id
              state: {{{state}}}
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        Assert.Equal(1, code);
        Assert.Contains("kept with region=EU, and this run takes region=US", error);
    }

    [Fact]
    public async Task A_Parameter_Added_To_The_Branch_That_Keeps_The_Cursor_Refuses_It()
    {
        var job = Path.Combine(_dir, "added.yaml");
        var state = Path.Combine(_dir, "state.json");
        string Load(string output, string declaration) => $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM range(5) t(id) WHERE id > ${{cursor://{{{state}}}|-1}}
              output: csv:{{{_dir}}}/{{{output}}}
              cursor: id
              state: {{{state}}}
            {{{declaration}}}
            """;
        File.WriteAllText(job, Load("out-load.csv", ""));
        Assert.Equal(0, (await RunAsync("--job", job)).Code);

        File.WriteAllText(job, Load("out-${{param://region}}.csv", """
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """));
        var (code, error) = await RunAsync("--job", job);

        Assert.Equal(1, code);
        Assert.Contains("kept with no values, and this run takes region=EU", error);
    }

    [Fact]
    public async Task The_State_File_Keeps_The_Values_The_Branches_Linked_To_Its_Own_Declare()
    {
        var job = Path.Combine(_dir, "kept.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            orders:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM range(5) t(id) WHERE '${{param://region}}' <> '' AND id > ${{cursor://{{{state}}}|-1}}
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            load:
              from: orders
              output: csv:{{{_dir}}}/out-load-${{param://since}}.csv
              cursor: id
              state: {{{state}}}
              parameters:
                since: { type: date, default: 2026-01-01 }
            tiered:
              from: orders
              provider-options:
                sql:
                  query: SELECT * FROM orders
              output: csv:{{{_dir}}}/out-${{param://tier}}.csv
              parameters:
                tier: { type: enum, values: [gold, silver], default: gold }
            peek:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT ${{cursor://{{{state}}}|-1}} AS last
              output: csv:{{{_dir}}}/out-peek-${{param://zone}}.csv
              parameters:
                zone: { type: enum, values: [north, south], default: north }
            landing:
              input: generate:1
              output: csv:{{{_dir}}}/out-${{param://batch}}.csv
              parameters:
                batch: { type: integer, default: 7 }
            """);

        var (code, error) = await RunAsync("--job", job);

        Assert.True(code == 0, error);
        var kept = DtPipe.Adapters.Shared.Cursor.CursorStateStore.ReadParameters(state);
        Assert.Equal(["region=EU", "since=2026-01-01", "tier=gold", "zone=north"], kept!.Select(p => $"{p.Key}={p.Value}").Order());
    }

    [Fact]
    public async Task A_State_File_No_Token_Reads_Is_Never_Judged()
    {
        var job = Path.Combine(_dir, "tracks.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM range(5) t(id)
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              cursor: id
              state: {{{state}}}
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        Assert.True(code == 0, error);
        Assert.Equal(["out-EU.csv", "out-US.csv"], Written);
    }

    [Fact]
    public async Task A_Token_That_Cites_A_File_No_Branch_Keeps_Is_Never_Judged()
    {
        var job = Path.Combine(_dir, "foreign.yaml");
        var other = Path.Combine(_dir, "other.json");
        Keep(other, "2", new Dictionary<string, string> { ["region"] = "EU" });
        File.WriteAllText(job, $$$"""
            regional:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM range(5) t(id) WHERE id > ${{cursor://{{{other}}}|-1}}
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        Assert.True(code == 0, error);
        Assert.Equal(["out-US.csv"], Written);
    }

    [Fact]
    public async Task A_Command_Line_Refuses_A_Cursor_Kept_With_Values_Before_It_Writes()
    {
        var state = Path.Combine(_dir, "state.json");
        Keep(state, "2", new Dictionary<string, string> { ["region"] = "EU" });

        var (code, error) = await RunAsync(
            "-i", "duck::memory:", "--query", $"SELECT id FROM range(5) t(id) WHERE id > ${{{{cursor://{state}|-1}}}}",
            "-o", "csv:" + Path.Combine(_dir, "out-line.csv"), "--cursor", "id", "--state", state);

        Assert.Equal(1, code);
        Assert.Contains("kept with region=EU, and this run takes no values", error);
        Assert.Empty(Written);
    }

    [Fact]
    public async Task Under_Edges_Only_A_Command_Line_Reads_No_State_File_To_Judge_It()
    {
        var state = Path.Combine(_dir, "state.json");
        Keep(state, "2", new Dictionary<string, string> { ["region"] = "EU" });

        var (code, error) = await RunAsync(
            "--edges-only", "-i", "arrow:-", "--filter", $"row.id > ${{{{cursor://{state}|-1}}}}",
            "-o", "arrow:-", "--cursor", "id", "--state", state);

        Assert.Equal(1, code);
        Assert.DoesNotContain("kept with", error);
    }

    [Fact]
    public async Task A_Value_A_Branch_Below_The_Cursor_Filters_By_Refuses_It()
    {
        var job = Path.Combine(_dir, "below.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            orders:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE id > ${{cursor://{{{state}}}|-1}}
              cursor: id
              state: {{{state}}}
            regional:
              from: orders
              provider-options:
                sql:
                  query: SELECT * FROM orders WHERE region = '${{param://region}}'
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, _) = await RunAsync("--job", job, "--params", "region=US");

        var us = Path.Combine(_dir, "out-US.csv");
        Assert.True(code == 1, $"exit {code}; out-US.csv: [{(File.Exists(us) ? File.ReadAllText(us).ReplaceLineEndings("|") : "absent")}]");
    }

    [Fact]
    public async Task A_State_Given_Beside_The_Job_Refuses_A_Value_Its_Cursor_Was_Not_Kept_With()
    {
        var job = Path.Combine(_dir, "beside-state.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE region = '${{param://region}}' AND id > ${{cursor://{{{state}}}|-1}}
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              cursor: id
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        Assert.Equal(0, (await RunAsync("--job", job, "--state", state)).Code);
        var (code, _) = await RunAsync("--job", job, "--state", state, "--params", "region=US");

        var us = Path.Combine(_dir, "out-US.csv");
        Assert.True(code == 1, $"exit {code}; out-US.csv: [{(File.Exists(us) ? File.ReadAllText(us).ReplaceLineEndings("|") : "absent")}]");
    }

    [Fact]
    public async Task A_Value_A_Branch_That_Reads_The_Cursor_Through_Its_Token_Alone_Filters_By_Refuses_It()
    {
        var job = Path.Combine(_dir, "token.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            regional:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE region = '${{param://region}}' AND id > ${{cursor://{{{state}}}|-1}}
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM (VALUES (1), (2), (3), (4), (5)) t(id)
              output: csv:{{{_dir}}}/load.csv
              cursor: id
              state: {{{state}}}
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        var us = Path.Combine(_dir, "out-US.csv");
        Assert.True(code == 1, $"exit {code}; out-US.csv: [{(File.Exists(us) ? File.ReadAllText(us).ReplaceLineEndings("|") : "absent")}]");
        Assert.Contains("kept with region=EU, and this run takes region=US", error);

        // A start given for the run reads no file, and the token still links its branch: the run keeps its region.
        Assert.Equal(0, (await RunAsync("--job", job, "--params", "region=US", "--cursor-from", "0")).Code);
        var kept = DtPipe.Adapters.Shared.Cursor.CursorStateStore.ReadParameters(state);
        Assert.Equal(["region=US"], kept!.Select(p => $"{p.Key}={p.Value}"));
    }

    [Fact]
    public async Task A_Value_A_Second_Sink_Of_The_Source_Filters_By_Refuses_The_Cursor_The_First_Keeps()
    {
        var job = Path.Combine(_dir, "two-sinks.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            orders:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE id > ${{cursor://{{{state}}}|-1}}
            load:
              from: orders
              output: csv:{{{_dir}}}/load.csv
              cursor: id
              state: {{{state}}}
            regional:
              from: orders
              provider-options:
                sql:
                  query: SELECT * FROM orders WHERE region = '${{param://region}}'
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        var us = Path.Combine(_dir, "out-US.csv");
        Assert.True(code == 1, $"exit {code}; out-US.csv: [{(File.Exists(us) ? File.ReadAllText(us).ReplaceLineEndings("|") : "absent")}]");
        Assert.Contains("kept with region=EU, and this run takes region=US", error);
    }

    [Fact]
    public async Task A_Branch_That_Takes_The_Token_Through_An_Anchor_Is_Linked_To_The_Cursor()
    {
        var job = Path.Combine(_dir, "anchor.yaml");
        var state = Path.Combine(_dir, "state.json");
        File.WriteAllText(job, $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM (VALUES (1), (2), (3), (4), (5)) t(id)
              output: csv:{{{_dir}}}/load.csv
              cursor: id
              state: {{{state}}}
            fresh:
              input: "duck::memory:"
              provider-options: &fresh
                duck-reader:
                  query: SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) WHERE id > ${{cursor://{{{state}}}|-1}}
              output: csv:{{{_dir}}}/fresh.csv
            regional:
              input: "duck::memory:"
              provider-options: *fresh
              transformers:
                - type: filter
                  mappings:
                    "row.region == '${{param://region}}'": ""
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        Assert.Equal(1, code);
        Assert.Contains("kept with region=EU, and this run takes region=US", error);
        Assert.Equal(["out-EU.csv"], Written);
    }

    [Fact]
    public async Task A_Branch_Whose_Query_File_Holds_The_Token_Is_Linked_To_The_Cursor()
    {
        var job = Path.Combine(_dir, "file.yaml");
        var state = Path.Combine(_dir, "state.json");
        var query = Path.Combine(_dir, "regional.sql");
        File.WriteAllText(query,
            "SELECT id, region FROM (VALUES (1, 'EU'), (2, 'EU'), (3, 'US'), (4, 'US'), (5, 'EU')) t(id, region) "
            + $"WHERE region = '${{{{param://region}}}}' AND id > ${{{{cursor://{state}|-1}}}}");
        File.WriteAllText(job, $$$"""
            regional:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: "@{{{query}}}"
              output: csv:{{{_dir}}}/out-${{param://region}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM (VALUES (1), (2), (3), (4), (5)) t(id)
              output: csv:{{{_dir}}}/load.csv
              cursor: id
              state: {{{state}}}
            """);

        Assert.Equal(0, (await RunAsync("--job", job)).Code);
        var (code, error) = await RunAsync("--job", job, "--params", "region=US");

        Assert.Equal(1, code);
        Assert.Contains("kept with region=EU, and this run takes region=US", error);
        Assert.Equal(["out-EU.csv"], Written);
    }

    private static void Keep(string path, string value, IReadOnlyDictionary<string, string> parameters) =>
        DtPipe.Adapters.Shared.Cursor.CursorStateStore.Save(
            path,
            new DtPipe.Core.Cursor.CursorValue("id", value, DtPipe.Core.Cursor.CursorType.Integer),
            new DtPipe.Core.Cursor.CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 1, "success"),
            parameters);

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
