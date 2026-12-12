using System.Text.RegularExpressions;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using Xunit;

namespace DtPipe.Tests.Unit.Processors;

/// <summary>
/// A SQL step reads a branch's cells by the schema the branch announces. A chain that ends in rows announces the
/// batches its bridge builds, so a column no step touched reaches the SQL step as its own value; cells of another
/// type than the one announced are refused naming the column, never read as other values.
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
    [InlineData("TIMESTAMP_S", "2024-01-01 10:00:00", "")]
    [InlineData("TIMESTAMP_MS", "2024-01-01 10:00:00.123", "")]
    [InlineData("TIMESTAMP_NS", "2024-01-01 10:00:00.123", "")]
    [InlineData("TIMESTAMP_MS", "2024-01-01 10:00:00.123", "--contract-save")]
    public async Task A_Column_A_Row_Step_Left_Alone_Reaches_The_Sql_Step_As_Its_Value(string type, string value, string tee)
    {
        var target = Path.Combine(_dir, "out.csv");
        // A contract tees the batches at the writer, which bridges the rows with no field of the reader's. A branch
        // takes the flag of the one before it, so the SQL step's branch names its own.
        string[] contract = tee == "" ? [] : [tee, Path.Combine(_dir, "a.contract.json")];
        string[] ownContract = tee == "" ? [] : [tee, Path.Combine(_dir, "sql.contract.json")];

        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", $"select 1::integer as o, '{value}'::{type} as v", "--format", "lbl:{o}",
            "--alias", "a", .. contract, "--from", "a", "--sql", "select v::varchar as v from a", "-o", $"csv:{target}", .. ownContract, "--no-stats"]);

        Assert.True(code == 0, output);
        Assert.Equal(["v", value], File.ReadAllLines(target));
    }

    [Fact]
    public async Task Cells_Of_Another_Type_Than_Announced_Are_Refused_Naming_The_Column()
    {
        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", "select 7::integer as v", "--mask", "v:#",
            "--alias", "a", "--from", "a", "--sql", "select v from a", "-o", $"csv:{Path.Combine(_dir, "out.csv")}", "--no-stats"]);

        Assert.Equal(1, code);
        Assert.Contains("Column 'v' is announced as int32 and its cells are utf8, which DuckDB would read as other values", output);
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
