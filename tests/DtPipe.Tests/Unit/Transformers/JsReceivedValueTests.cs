using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DtPipe.Transformers.Arrow.Filter;
using DtPipe.Transformers.Row.Compute;
using DtPipe.Transformers.Row.Expand;
using DtPipe.Transformers.Row.Window;
using DtPipe.Transformers.Services;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

/// <summary>
/// What a script receives and hands back crosses one boundary (<see cref="JsValueConversion"/>), whatever the step: a
/// value it hands back as it came is the value received, a calculation JavaScript would round is refused naming the
/// column, and one it does exactly is exact.
/// </summary>
public class JsReceivedValueTests : IDisposable
{
    private readonly JsEngineProvider _js = new();

    public void Dispose() => _js.Dispose();

    /// <summary>Values a JavaScript number or a <c>Date</c> does not hold, beside a small one that both do.</summary>
    private static readonly (PipeColumnInfo Column, object Value)[] Received =
    [
        (new("small", typeof(long), true), 5L),
        (new("i", typeof(long), true), 9007199254740993L),
        (new("u", typeof(ulong), true), ulong.MaxValue),
        (new("h", typeof(Int128), true), Int128.MaxValue),
        (new("whole", typeof(decimal), true, Precision: 20, Scale: 0), 12345678901234567891m),
        (new("m", typeof(decimal), true, Precision: 20, Scale: 3), 12345678901234567.891m),
        (new("padded", typeof(decimal), true, Precision: 38, Scale: 19), 236.3000000000000000000m),
        (new("t", typeof(DateTime), true), new DateTime(2024, 7, 2, 3, 4, 5).AddTicks(1234560)),
        (new("before1970", typeof(DateTime), true), new DateTime(1970, 1, 1).AddTicks(-10)),
        (new("z", typeof(DateTimeOffset), true), new DateTimeOffset(2024, 7, 2, 3, 4, 5, TimeSpan.Zero).AddTicks(1234560)),
        (new("items", typeof(List<long>), true), new List<object?> { 9007199254740993L }),
    ];

    private static readonly List<PipeColumnInfo> Columns = Received.Select(r => r.Column).ToList();
    private static readonly object?[] Row = Received.Select(r => (object?)r.Value).ToArray();

    [Theory]
    [InlineData("compute")]
    [InlineData("expand")]
    [InlineData("expand twice")]
    [InlineData("window of one")]
    [InlineData("window of all")]
    public async Task A_Value_A_Script_Hands_Back_Is_The_Value_It_Received(string step)
    {
        const string copy = "[{ ...row, items: row.items.map(x => x) }]";
        const string copies = "rows.map(row => ({ ...row, items: row.items.map(x => x) }))";
        IColumnarTransformer transformer = step switch
        {
            "compute" => new ComputeDataTransformer(new ComputeOptions { Compute = [.. Columns.Select(c => $"{c.Name}:row.{c.Name}")] }, _js),
            "expand" => new ExpandDataTransformer(new ExpandOptions { Expand = [copy] }, _js),
            "expand twice" => new ExpandDataTransformer(new ExpandOptions { Expand = [copy, copy] }, _js),
            "window of one" => new WindowDataTransformer(new WindowOptions { Count = 1, Script = copies }, _js),
            _ => new WindowDataTransformer(new WindowOptions { Script = copies }, _js),
        };
        await transformer.InitializeAsync(Columns);

        var rows = StepRows.Transform(transformer, Columns, Row).Concat(StepRows.Flush(transformer));

        Assert.Equal(Row, Assert.Single(rows));
    }

    [Theory]
    [InlineData("row.i + 1", "column 'i'")]
    [InlineData("Math.floor(row.whole / 2)", "column 'whole'")]
    [InlineData("row.m * 2", "column 'm'")]
    [InlineData("row.m.toFixed(1)", "column 'm'")]
    [InlineData("row.m > 1", "column 'm'")]
    public async Task A_Calculation_That_Would_Round_A_Received_Value_Is_Refused_Naming_Its_Column(string script, string column)
    {
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => Compute($"v:double:{script}"));

        Assert.Contains(column, refusal.Message);
        Assert.Contains("parseFloat", refusal.Message);
    }

    [Theory]
    [InlineData("v:int64:BigInt(row.i) + BigInt(row.small)", 9007199254740998L)]
    [InlineData("v:bool:row.i > 9007199254740992 && row.i === 9007199254740993n", true)]
    [InlineData("v:bool:row.m === row.m && row.m == row.m", true)]
    [InlineData("v:double:parseFloat(row.m) * 2", 24691357802469136d)]
    [InlineData("v:string:`${row.i} ${row.m}`", "9007199254740993 12345678901234567.891")]
    [InlineData("v:string:JSON.stringify({ i: row.i, m: row.m, items: row.items })", """{"i":9007199254740993,"m":12345678901234567.891,"items":[9007199254740993]}""")]
    public async Task What_JavaScript_Does_Exactly_Is_Exact(string compute, object expected)
        => Assert.Equal(expected, await Compute(compute));

    [Fact]
    public async Task A_Date_A_Script_Moves_Is_What_It_Computed_To_The_Millisecond()
        => Assert.Equal(
            new DateTime(2024, 7, 2, 3, 0, 5, 123),
            await Compute("v:datetime:const d = row.t; d.setMinutes(0); return d;"));

    [Fact]
    public async Task A_Filter_Compares_A_Whole_Number_Past_The_Safe_Integers_Exactly()
    {
        var filter = new FilterDataTransformer(new FilterOptions { Filters = ["row.i > 9007199254740992", "row.i != 9007199254740992"] }, _js);
        await filter.InitializeAsync(Columns);

        Assert.Single(StepRows.Transform(filter, Columns, Row));
    }

    private async Task<object?> Compute(string mapping)
    {
        var transformer = new ComputeDataTransformer(new ComputeOptions { Compute = [mapping] }, _js);
        await transformer.InitializeAsync(Columns);
        return StepRows.TransformOne(transformer, Columns, Row)![^1];
    }
}
