using System.Text.RegularExpressions;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using Xunit;

namespace DtPipe.Tests.Unit.Processors;

/// <summary>
/// A SQL step reads a branch's cells by the schema the branch announces, and DuckDB tells no other layout from it:
/// cells of another type than the one announced are refused naming the column, never read as other values. A merge
/// reads each batch by its own arrays, so a branch whose cells differ from its announcement merges as it is.
/// </summary>
[Collection("console-serial")]
public sealed class SqlStepAnnouncedTypeTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-announced-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("select 7::integer as v", "--mask", "v:#", "int32 and its cells are utf8")]
    [InlineData("select 1::integer as o, '2024-01-01 10:00:00.123'::timestamp_ms as v", "--format", "lbl:{o}",
        "timestamp[Millisecond, no zone] and its cells are timestamp[Microsecond, no zone]")]
    public async Task Cells_Of_Another_Type_Than_Announced_Are_Refused_Naming_The_Column(string query, string step, string value, string types)
    {
        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", query, step, value,
            "--alias", "a", "--from", "a", "--sql", "select v from a", "-o", $"csv:{Path.Combine(_dir, "out.csv")}", "--no-stats"]);

        Assert.Equal(1, code);
        Assert.Contains($"Column 'v' is announced as {types}, which DuckDB would read as other values", output);
    }

    [Fact]
    public async Task A_Branch_A_Row_Step_Went_Through_Merges_With_Its_Own_Values()
    {
        var target = Path.Combine(_dir, "merged.csv");
        const string moment = "'2024-01-01 10:00:00.123'::timestamp_ms";

        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", $"select 1::integer as o, {moment} as v", "--format", "lbl:{o}", "--alias", "a",
            "-i", "duck::memory:", "-q", $"select 2::integer as o, {moment} as v, 'x' as lbl", "--alias", "b",
            "--from", "a,b", "--merge", "-o", $"csv:{target}", "--no-stats"]);

        Assert.True(code == 0, output);
        Assert.Equal(["1,2024-01-01 10:00:00.123000,1", "2,2024-01-01 10:00:00.123000,x"], File.ReadAllLines(target).Skip(1).Order());
    }

    [Fact]
    public void DuckDB_Reads_Cells_Alike_Across_A_Zone_A_Precision_Or_Text_As_Binary_But_Not_A_Unit_Scale_Or_Layout()
    {
        var micro = new TimestampType(TimeUnit.Microsecond, (string?)null);
        Assert.True(DuckDbArrowColumn.ReadsAlike(new TimestampType(TimeUnit.Microsecond, "UTC"), micro));
        Assert.True(DuckDbArrowColumn.ReadsAlike(new Decimal128Type(38, 2), new Decimal128Type(10, 2)));
        Assert.True(DuckDbArrowColumn.ReadsAlike(new ListType(new TimestampType(TimeUnit.Microsecond, "UTC")), new ListType(micro)));
        Assert.True(DuckDbArrowColumn.ReadsAlike(StringType.Default, BinaryType.Default));

        Assert.False(DuckDbArrowColumn.ReadsAlike(micro, new TimestampType(TimeUnit.Millisecond, (string?)null)));
        Assert.False(DuckDbArrowColumn.ReadsAlike(new Decimal128Type(38, 18), new Decimal128Type(38, 2)));
        Assert.False(DuckDbArrowColumn.ReadsAlike(StringType.Default, LargeStringType.Default));
        Assert.False(DuckDbArrowColumn.ReadsAlike(BinaryType.Default, StringType.Default));
        Assert.False(DuckDbArrowColumn.ReadsAlike(Date32Type.Default, Int32Type.Default));
        Assert.False(DuckDbArrowColumn.ReadsAlike(new ListType(micro), new ListType(new TimestampType(TimeUnit.Millisecond, (string?)null))));
    }

    // The console wraps a message at its width; the refusal is read on one line.
    private static async Task<(int Code, string Output)> RunAsync(string[] args)
    {
        var (code, output) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(args));
        return (code, Regex.Replace(output, @"\s+", " "));
    }
}
