using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using Parquet;
using Xunit;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>The file the writer leaves: the Parquet types its columns take, the row groups it cuts, and what a reader of an older release still reads.</summary>
public sealed class ParquetFileShapeTests : IDisposable
{
    private readonly string _path = Path.Combine(Directory.CreateTempSubdirectory("dtpipe-shape-").FullName, "out.parquet");

    public void Dispose()
    {
        try { Directory.Delete(Path.GetDirectoryName(_path)!, recursive: true); } catch { /* best effort */ }
    }

    private async Task WriteAsync(IReadOnlyList<PipeColumnInfo> columns, params RecordBatch[] batches)
        => await WriteAsync(null, columns, batches);

    private async Task WriteAsync(ParquetPageProfile? pages, IReadOnlyList<PipeColumnInfo> columns, params RecordBatch[] batches)
    {
        await using var writer = new ParquetDataWriter(_path, pages);
        await writer.InitializeAsync(columns);
        foreach (var batch in batches) await writer.WriteRecordBatchAsync(batch);
        await writer.CompleteAsync();
    }

    private static RecordBatch Batch(Field field, IArrowArray column) => new(new Schema([field], null), [column], column.Length);

    private static TimestampArray Moments(TimeUnit unit, string? zone, params long[] counts)
    {
        var builder = new ArrowBuffer.Builder<long>();
        foreach (var count in counts) builder.Append(count);
        return new TimestampArray(new TimestampType(unit, zone), builder.Build(), ArrowBuffer.Empty, counts.Length, 0, 0);
    }

    [Fact]
    public async Task A_Moment_Is_An_Int64_Of_The_Columns_Unit_Whose_Zone_Says_Whether_It_Is_An_Instant()
    {
        var wall = Moments(TimeUnit.Microsecond, null, 1);
        var instant = Moments(TimeUnit.Microsecond, "UTC", 1);
        var empty = Moments(TimeUnit.Microsecond, "", 1);
        var nanoseconds = Moments(TimeUnit.Nanosecond, null, 1);
        var fields = new[] { "wall", "instant", "empty", "nanoseconds" }
            .Zip<string, IArrowArray, Field>([wall, instant, empty, nanoseconds], (name, a) => new Field(name, a.Data.DataType, true)).ToList();
        var schema = new Schema(fields, null);

        await WriteAsync(fields.Select(f => new PipeColumnInfo(f)).ToList(), new RecordBatch(schema, [wall, instant, empty, nanoseconds], 1));

        Assert.Equal("INT64 | TIMESTAMP_MICROS | TimestampType(isAdjustedToUTC=0, unit=TimeUnit(MILLIS=<null>, MICROS=MicroSeconds(), NANOS=<null>))", ParquetReadback.Storage(_path, "wall"));
        Assert.Contains("isAdjustedToUTC=1", ParquetReadback.Storage(_path, "instant"));
        Assert.Contains("isAdjustedToUTC=0", ParquetReadback.Storage(_path, "empty"));
        Assert.StartsWith("INT64 | ", ParquetReadback.Storage(_path, "nanoseconds"));
        Assert.Contains("NANOS=NanoSeconds()", ParquetReadback.Storage(_path, "nanoseconds"));
    }

    [Fact]
    public async Task A_Null_Binary_Is_Not_An_Empty_One_And_No_Schema_Of_Ours_Is_Written()
    {
        var field = new Field("v", BinaryType.Default, true);
        var cells = new BinaryArray.Builder().Append(new byte[] { 1 }).AppendNull().Append(System.ReadOnlySpan<byte>.Empty).Build();

        await WriteAsync([new PipeColumnInfo(field)], Batch(field, cells));

        Assert.Equal("false | true | false", ParquetReadback.Scalar(_path, "SELECT string_agg((v IS NULL)::VARCHAR, ' | ') FROM {file}"));
        Assert.Equal("0", ParquetReadback.Scalar(_path, $"SELECT count(*)::VARCHAR FROM parquet_kv_metadata('{_path}')"));
    }

    [Fact]
    public async Task Batches_Of_A_Run_Go_Into_One_Row_Group_And_A_Run_With_No_Batch_Keeps_Its_Columns()
    {
        var field = new Field("v", Int32Type.Default, true);
        IArrowArray Ints(int value) => new Int32Array.Builder().Append(value).Build();

        await WriteAsync([new PipeColumnInfo(field)], Batch(field, Ints(1)), Batch(field, Ints(2)), Batch(field, Ints(3)));
        Assert.Equal("1", ParquetReadback.Scalar(_path, $"SELECT num_row_groups::VARCHAR FROM parquet_file_metadata('{_path}')"));
        Assert.Equal("3", ParquetReadback.Scalar(_path, "SELECT count(*)::VARCHAR FROM {file}"));

        File.Delete(_path);
        await WriteAsync([new PipeColumnInfo(field)]);
        Assert.Equal("0", ParquetReadback.Scalar(_path, $"SELECT num_row_groups::VARCHAR FROM parquet_file_metadata('{_path}')"));
        Assert.Equal("INTEGER", ParquetReadback.Scalar(_path, "SELECT typeof(v) FROM (SELECT * FROM {file}) UNION ALL SELECT 'INTEGER' LIMIT 1"));
    }

    [Fact]
    public async Task A_Run_That_Never_Completes_Leaves_No_File_A_Reader_Could_Take_For_Whole()
    {
        var field = new Field("v", Int32Type.Default, true);
        await using (var writer = new ParquetDataWriter(_path))
        {
            await writer.InitializeAsync([new PipeColumnInfo(field)]);
            await writer.WriteRecordBatchAsync(Batch(field, new Int32Array.Builder().Append(1).Build()));
        }

        // The footer is the last thing a run writes, and it never got there: what is left is no Parquet file.
        if (File.Exists(_path))
            Assert.ThrowsAny<Exception>(() => ParquetReadback.Scalar(_path, "SELECT count(*)::VARCHAR FROM {file}"));
    }

    /// <summary>
    /// A file written in the V1Plain profile is read by a node still on the release before the encoder changed: the
    /// pages and encodings of booleans, moments, decimals and lists are the plain ones.
    /// </summary>
    [Fact]
    public async Task A_V1Plain_File_Reads_Through_Parquet_Net()
    {
        var flags = new BooleanArray.Builder().Append(true).AppendNull().Append(false).Build();
        var moments = Moments(TimeUnit.Microsecond, null, 1_000_000, 2_000_000, 3_000_000);
        var decimals = new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(1.25m).Append(2.5m).Append(-3m).Build();
        var item = new Field("item", Int64Type.Default, true);
        var lists = new ListArray(new ListType(item), 3, new ArrowBuffer.Builder<int>().Append(0).Append(2).Append(2).Append(3).Build(),
            new Int64Array.Builder().Append(10).Append(20).Append(30).Build(), ArrowBuffer.Empty);
        var fields = new[] { new Field("flag", flags.Data.DataType, true), new Field("moment", moments.Data.DataType, true),
            new Field("amount", decimals.Data.DataType, true), new Field("list", lists.Data.DataType, true) };

        await WriteAsync(ParquetPageProfile.V1Plain, fields.Select(f => new PipeColumnInfo(f)).ToList(), new RecordBatch(new Schema(fields, null), [flags, moments, decimals, lists], 3));

        await using var stream = File.OpenRead(_path);
        await using var reader = await ParquetReader.CreateAsync(stream);
        using var group = reader.OpenRowGroupReader(0);
        var read = new bool?[3];
        await group.ReadAsync<bool>(reader.Schema.DataFields[0], read);
        Assert.Equal([true, null, false], read);
        var times = new DateTime?[3];
        await group.ReadAsync<DateTime>(reader.Schema.DataFields[1], times);
        Assert.Equal(new DateTime(1970, 1, 1, 0, 0, 2), times[1]);
        var amounts = new decimal?[3];
        await group.ReadAsync<decimal>(reader.Schema.DataFields[2], amounts);
        Assert.Equal([1.25m, 2.5m, -3m], amounts);
        var elements = new long[4];
        await group.ReadRawAsync<long>(reader.Schema.DataFields[3], elements, new int[4], new int[4]);
        Assert.Equal([10L, 20L, 30L], elements.Where(value => value != 0));
    }
}
