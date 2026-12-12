using System.Text.RegularExpressions;
using System.Threading.Channels;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Processors.DuckDB;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Processors;

/// <summary>
/// A branch announces the schema of the batches it sends, so a SQL step reads every cell by the type it is in: a step
/// before it, on Arrow or on rows, hands on the values the source gave. DuckDB tells no other layout from the one it is
/// told, and still refuses a cell of another type than announced, naming the column. A merge judges each branch by what
/// it sends and reads each batch by its own arrays.
/// </summary>
[Collection("console-serial")]
public sealed class SqlStepAnnouncedTypeTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-announced-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private const string Bools = "select (i % 3 = 0) as b, i from range(4) r(i)";

    [Theory]
    // A step that rewrites a column.
    [InlineData("select 7::integer as v", "--mask", "v:#", "select v from a", new[] { "7" })]
    [InlineData("select 7::integer as v", "--format", "v:{v}", "select v from a", new[] { "7" })]
    [InlineData("select '2024-01-01 10:00:07'::timestamp_s as v", "--compute", "v:null", "select v from a", new[] { "" })]
    // A column a step leaves alone, the stream going through rows.
    [InlineData("select 1::integer as o, '2024-01-01 10:00:00.123'::timestamp_ms as v", "--format", "lbl:{o}", "select v from a", new[] { "2024-01-01 10:00:00.123000" })]
    [InlineData("select 1::integer as o, '2024-01-01 10:00:07'::timestamp_s as v", "--format", "lbl:{o}", "select v from a", new[] { "2024-01-01 10:00:07.000000" })]
    [InlineData("select 1::integer as o, '2024-01-01 10:00:00.123456'::timestamp_ns as v", "--format", "lbl:{o}", "select v from a", new[] { "2024-01-01 10:00:00.123456" })]
    // A column a step renames.
    [InlineData("select '2024-01-01 10:00:00.123'::timestamp_ms as t", "--rename", "t:v", "select v from a", new[] { "2024-01-01 10:00:00.123000" })]
    [InlineData("select '2024-01-01 10:00:07'::timestamp_s as t", "--rename", "t:v", "select v from a", new[] { "2024-01-01 10:00:07.000000" })]
    // A boolean of duck:, an int8 under the arrow.bool8 extension.
    [InlineData(Bools, "--rename", "b:v", "select v from a order by i", new[] { "true", "false", "false", "true" })]
    [InlineData(Bools, "--compute", "x:'k'", "select b from a order by i", new[] { "true", "false", "false", "true" })]
    [InlineData(Bools, "--format", "lbl:{i}", "select b from a order by i", new[] { "true", "false", "false", "true" })]
    public async Task A_Step_Before_The_SQL_Hands_On_The_Values_It_Announces(string query, string step, string value, string sql, string[] expected)
    {
        var target = Path.Combine(_dir, "out.csv");

        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", query, step, value,
            "--alias", "a", "--from", "a", "--sql", sql, "-o", $"csv:{target}", "--no-stats"]);

        Assert.True(code == 0, output);
        Assert.Equal(expected, File.ReadAllLines(target).Skip(1));
    }

    [Fact]
    public async Task Cells_Of_Another_Type_Than_Announced_Are_Refused_Naming_The_Column()
    {
        var announced = new Schema([new Field("v", Int32Type.Default, true)], null);
        var sent = new Schema([new Field("v", StringType.Default, true)], null);
        var channel = Channel.CreateUnbounded<RecordBatch>();
        channel.Writer.TryWrite(new RecordBatch(sent, [new StringArray.Builder().Append("7").Build()], 1));
        channel.Writer.Complete();
        var registry = new MemoryChannelRegistry();
        registry.RegisterArrowChannel("a", channel, announced);
        registry.UpdateArrowChannelSchema("a", announced);
        await using var processor = new DuckDBSqlProcessor(
            registry, "select v from a", "a", "a", refAliases: [], refChannelAliases: [], NullLogger<DuckDBSqlProcessor>.Instance);

        var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await processor.OpenAsync();
            await foreach (var batch in processor.ReadRecordBatchesAsync()) batch.Dispose();
        });

        Assert.Contains("Column 'v' is announced as int32 and its cells are utf8, which DuckDB would read as other values", ex.Message);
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
    public async Task A_Branch_A_Row_Step_Went_Through_Merges_Into_Arrow_With_The_Fields_Of_The_Other()
    {
        var target = Path.Combine(_dir, "merged.arrow");
        const string moment = "'2024-01-01 10:00:00.123'::timestamp_ms";

        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", $"select 1::integer as o, {moment} as v", "--format", "lbl:{o}", "--alias", "a",
            "-i", "duck::memory:", "-q", $"select 2::integer as o, {moment} as v, 'x' as lbl", "--alias", "b",
            "--from", "a,b", "--merge", "-o", $"arrow:{target}", "--no-stats"]);

        Assert.True(code == 0, output);
        var (readCode, readOutput) = await RunAsync(["-i", $"arrow:{target}", "-o", $"csv:{target}.csv", "--no-stats"]);
        Assert.True(readCode == 0, readOutput);
        Assert.Equal(["1,2024-01-01 10:00:00.123000,1", "2,2024-01-01 10:00:00.123000,x"], File.ReadAllLines($"{target}.csv").Skip(1).Order());
    }

    [Fact]
    public async Task A_Branch_That_Rewrites_A_Timestamp_Merges_With_One_That_Keeps_It_In_Its_Unit()
    {
        var target = Path.Combine(_dir, "merged.csv");

        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", "select '2024-01-01 10:00:07'::timestamp_s as t", "--compute", "t:null", "--alias", "a",
            "-i", "duck::memory:", "-q", "select '2024-01-01 10:00:08'::timestamp_s as t", "--alias", "b",
            "--from", "a,b", "--merge", "-o", $"csv:{target}", "--no-stats"]);

        Assert.True(code == 0, output);
        Assert.Equal(["", "2024-01-01 10:00:08.000000"], File.ReadAllLines(target).Skip(1));
    }

    [Fact]
    public async Task A_Merge_Of_Columns_Whose_Cells_Are_Of_Two_Types_Is_Refused_Naming_The_Column()
    {
        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", "select 7::integer as v", "--mask", "v:#", "--alias", "a",
            "-i", "duck::memory:", "-q", "select 8::integer as v", "--alias", "b",
            "--from", "a,b", "--merge", "-o", $"csv:{Path.Combine(_dir, "merged.csv")}", "--no-stats"]);

        Assert.Equal(1, code);
        Assert.Contains("--merge: channels 'a' and 'b' do not share a schema: column 'v' is utf8 in 'a' and int32 in 'b'", output);
    }

    // The second branch sorts the source both read, so its first batch comes once the merge has read the first branch.
    [Fact]
    public async Task A_Merge_Reads_A_Branch_Before_The_Next_One_Has_Sent_A_Batch()
    {
        var target = Path.Combine(_dir, "merged.csv");

        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", "select i as id from range(200000) r(i)", "--alias", "s",
            "--from", "s", "--alias", "x",
            "--from", "s", "--sql", "select * from s order by id desc", "--alias", "y",
            "--from", "x,y", "--merge", "-o", $"csv:{target}", "--no-stats"]).WaitAsync(TimeSpan.FromMinutes(2));

        Assert.True(code == 0, output);
        Assert.Equal(400_001, File.ReadLines(target).Count());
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
