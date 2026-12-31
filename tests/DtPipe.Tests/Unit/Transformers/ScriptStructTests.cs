using AwesomeAssertions;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

/// <summary>
/// The struct a script hands back, at any depth: a key is the field spelled so, else the one that differs by case alone, and a
/// value no field holds stops the run by its path. Passed over, the value was lost in code 0.
/// </summary>
[Collection("console-serial")]
public sealed class ScriptStructTests : IDisposable
{
    private const string Struct = "SELECT {'x': 1} AS s";

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-script-struct-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    [Theory]
    [InlineData("'s.y'", Struct, "--compute", "s:({ ...row.s, y: 9 })")]
    [InlineData("'s.y'", Struct, "--compute", "s:const t = row.s; t.y = 9; return t")]
    [InlineData("'s.z'", "SELECT {'x': 1} AS s, {'x': 2, 'z': 3} AS t", "--compute", "s:row.t")]
    [InlineData("'s.y'", Struct, "--expand", "[{ s: { x: 1, y: 9 } }]")]
    [InlineData("'s.y'", Struct, "--window-count", "1", "--window-script", "[{ s: { x: 1, y: 9 } }]")]
    [InlineData("'l[].y'", "SELECT [{'x': 1}] AS l", "--compute", "l:[{ x: 1, y: 9 }]")]
    [InlineData("'s.t.y'", "SELECT {'t': {'x': 1}} AS s", "--compute", "s:({ t: { x: 1, y: 9 } })")]
    [InlineData("'s.x' and 's.X'", Struct, "--compute", "s:({ ...row.s, X: 9 })")]
    [InlineData("'s.x' and 's.X'", Struct, "--compute", "s:({ ...row.s, X: null })")]
    public async Task A_Value_No_Field_Holds_Is_Refused_By_Its_Path(string told, string query, params string[] step)
    {
        var (code, output, _) = await RunAsync(query, step);

        code.Should().Be(1, output);
        output.Should().Contain(told);
    }

    [Theory]
    [InlineData("{\"s\":{\"x\":9}}", Struct, "--compute", "s:({ X: 9 })")]
    [InlineData("{\"l\":[{\"x\":9}]}", "SELECT [{'x': 1}] AS l", "--expand", "[{ l: [{ X: 9 }] }]")]
    [InlineData("{\"s\":{\"x\":null}}", Struct, "--compute", "s:({})")]
    [InlineData("{\"s\":{\"x\":2}}", Struct, "--compute", "s:({ x: 2, y: null })")]
    [InlineData("{\"s\":{\"x\":1}}", Struct, "--compute", "s:({ ...row.s })")]
    public async Task What_Every_Value_Has_A_Field_For_Is_Written(string expected, string query, params string[] step)
    {
        var (code, output, target) = await RunAsync(query, step);

        code.Should().Be(0, output);
        (await File.ReadAllLinesAsync(target, TestContext.Current.CancellationToken)).Should().Equal(expected);
    }

    private async Task<(int Code, string Output, string Target)> RunAsync(string query, string[] step)
    {
        var target = Path.Combine(_dir, "out.jsonl");
        var (code, output) = await PipeRun.RunAsync(["-i", "duck::memory:", "--query", query, .. step, "-o", $"jsonl:{target}", "--no-stats"]);
        return (code, output, target);
    }
}
