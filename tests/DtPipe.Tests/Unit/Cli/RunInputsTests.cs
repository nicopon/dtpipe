using DtPipe.Adapters.Shared.Cursor;
using DtPipe.Cli.Expressions;
using DtPipe.Cli.Incremental;
using DtPipe.Configuration;
using DtPipe.Core.Cursor;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// A run shows what it took from outside its text: the value each cursor token read and where from, and the values of its
/// parameters, a default marked. Each line is shown once, however often the text is read.
/// </summary>
[Collection("console-serial")]
public sealed class RunInputsTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-run-inputs-" + Guid.NewGuid().ToString("N"));

    public RunInputsTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static Task<string?> Cursor(string expression) => new CursorInterpolator().TryResolveAsync(expression, CancellationToken.None);

    [Fact]
    public void A_Line_Is_Taken_Once_And_Nothing_Is_Kept_Outside_A_Run()
    {
        RunInputs.Note("outside");
        Assert.Empty(RunInputs.Take());

        using var run = RunInputs.Arm();
        RunInputs.Note("a");
        RunInputs.Note("a");
        Assert.Equal(["a"], RunInputs.Take());
        RunInputs.Note("a");
        Assert.Empty(RunInputs.Take());
    }

    [Fact]
    public async Task A_Cursor_Token_Says_The_Value_It_Read_And_Where_From()
    {
        var state = Path.Combine(_dir, "orders.json");
        using var run = RunInputs.Arm();

        await Cursor($"cursor://{state}|-1");
        CursorStateStore.Save(state, new CursorValue("id", "4", CursorType.Integer), new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 5, "success"));
        await Cursor($"cursor://{state}|-1");
        using (CursorOverride.Arm("2")) await Cursor($"cursor://{state}|-1");

        Assert.Equal(
            [$"Cursor read: -1 (the token's default: {state} keeps none)", $"Cursor read: 4 (kept in {state})", "Cursor read: 2 (given by --cursor-from)"],
            RunInputs.Take());
    }

    [Fact]
    public void A_Cursor_Token_Of_A_Job_Says_The_Entry_It_Read_By_Its_Key_And_Nothing_Of_The_Reading_That_Learns_The_Key()
    {
        var state = Path.Combine(_dir, "regional.json");
        CursorStateStore.Save(
            state, new CursorValue("id", "4", CursorType.Integer), new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 5, "success"),
            key: new Dictionary<string, string> { ["region"] = "EU" });
        var job = $$$"""
            load:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT * FROM t WHERE region = '${{param://region}}' AND id > ${{cursor://{{{state}}}|-1}}
              output: csv:out-${{param://region}}.csv
              cursor: id
              state: {{{state}}}
              parameters:
                region: { type: enum, values: [EU, US], default: EU, cursor: per-value }
            """;
        using var run = RunInputs.Arm();

        JobFileParser.ParseContent(job);
        using (ParameterOverride.Arm(new Dictionary<string, string> { ["region"] = "US" })) JobFileParser.ParseContent(job);

        Assert.Equal(
            ["Parameters: region=EU (default)", $"Cursor read: 4 (kept in {state} for region=EU)",
             "Parameters: region=US", $"Cursor read: -1 (the token's default: {state} keeps none for region=US)"],
            RunInputs.Take());
    }

    [Fact]
    public void A_Job_File_Says_The_Values_Of_Its_Parameters_A_Default_Marked()
    {
        const string job = """
            load:
              input: generate:1
              output: csv:out-${{param://region}}-${{param://since}}.csv
              parameters:
                region: { type: enum, values: [EU, US], default: EU }
                since: { type: date, default: "2026-01-01" }
            """;
        using var run = RunInputs.Arm();
        using var given = ParameterOverride.Arm(new Dictionary<string, string> { ["region"] = "US" });

        JobFileParser.ParseContent(job);

        Assert.Equal(["Parameters: region=US, since=2026-01-01 (default)"], RunInputs.Take());
    }
}
