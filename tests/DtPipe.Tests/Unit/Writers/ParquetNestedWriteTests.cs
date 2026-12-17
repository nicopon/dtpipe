using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>A nested column is written so that a third party reads it back as it was given, and one the file has no form for is refused before the target.</summary>
[Collection("console-serial")]
public sealed class ParquetNestedWriteTests : IDisposable
{
    private const string Id = "6f9619ff-8b86-d011-b42d-00c04fc964ff";
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-nested-write-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task A_Nested_Column_Reads_Back_As_DuckDB_Gave_It()
    {
        var target = Path.Combine(_dir, "nested.parquet");
        var (code, output) = await PipeRun.RunAsync(
            "-i", "duck::memory:", "-q", $$"""
            SELECT {'flag': true, 'u': '{{Id}}'::UUID} AS st,
                   [true, NULL] AS lb,
                   ['{{Id}}'::UUID] AS lu,
                   MAP {'{{Id}}'::UUID: 7} AS mu,
                   ['a', NULL, ''] AS ls,
                   [[DATE '2024-01-02']] AS ld,
                   ['0.000000000000000000000000000001'::DECIMAL(38,30)] AS dec
            """,
            "-o", $"parquet:{target}", "--no-stats");

        Assert.True(code == 0, output);
        Assert.Equal("STRUCT(flag BOOLEAN, u UUID) | {'flag': true, 'u': " + Id + "}", ParquetReadback.Typed(target, "st"));
        Assert.Equal("BOOLEAN[] | [true, NULL]", ParquetReadback.Typed(target, "lb"));
        Assert.Equal($"UUID[] | [{Id}]", ParquetReadback.Typed(target, "lu"));
        Assert.Equal($"MAP(UUID, INTEGER) | {{{Id}=7}}", ParquetReadback.Typed(target, "mu"));
        Assert.Equal("VARCHAR[] | [a, NULL, '']", ParquetReadback.Typed(target, "ls"));
        Assert.Equal("DATE[][] | [[2024-01-02]]", ParquetReadback.Typed(target, "ld"));
        Assert.Equal("DECIMAL(38,30)[] | [0.000000000000000000000000000001]", ParquetReadback.Typed(target, "dec"));
    }

    [Fact]
    public async Task A_Column_In_Seconds_Beside_A_List_Leaves_The_Lists_Elements_Their_Name()
    {
        var source = Path.Combine(_dir, "seconds.arrow");
        var moments = new TimestampArray.Builder(new TimestampType(TimeUnit.Second, (string?)null))
            .Append(new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero)).Build();
        var item = new Field("item", Int32Type.Default, true);
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(2).Build();
        var lists = new ListArray(new ListType(item), 1, offsets, new Int32Array.Builder().Append(1).Append(2).Build(), ArrowBuffer.Empty);
        var schema = new Schema([new Field("s", moments.Data.DataType, true), new Field("l", lists.Data.DataType, true)], null);
        await using (var stream = File.Create(source))
        using (var writer = new ArrowFileWriter(stream, schema))
        {
            await writer.WriteRecordBatchAsync(new RecordBatch(schema, [moments, lists], 1));
            await writer.WriteEndAsync();
        }

        var target = Path.Combine(_dir, "seconds.parquet");
        var (code, output) = await PipeRun.RunAsync("-i", source, "-o", $"parquet:{target}", "--no-stats");

        Assert.True(code == 0, output);
        Assert.Equal("TIMESTAMP | 2024-01-02 03:04:05", ParquetReadback.Typed(target, "s"));
        Assert.Equal("INTEGER[] | [1, 2]", ParquetReadback.Typed(target, "l"));
    }

    /// <summary>A decimal of 32, 64 or 256 bits is announced as a 128-bit one: every row goes through it, not the first alone.</summary>
    [Fact]
    public async Task A_Decimal_Stored_On_Another_Width_Is_Written_Row_By_Row()
    {
        var source = Path.Combine(_dir, "decimals.arrow");
        var small = new Decimal32Array.Builder(new Decimal32Type(9, 2)).Append(1111.11m).Append(-2222.22m).Append(3333.33m).Build();
        var medium = new Decimal64Array.Builder(new Decimal64Type(18, 2)).Append(11111111.11m).Append(-22222222.22m).Append(33333333.33m).Build();
        var wide = new Decimal256Array.Builder(new Decimal256Type(38, 10)).Append(1.0000000001m).Append(-2.0000000002m).Append(3.0000000003m).Build();
        var schema = new Schema([new Field("a", small.Data.DataType, true), new Field("b", medium.Data.DataType, true), new Field("c", wide.Data.DataType, true)], null);
        using (var stream = File.Create(source))
        using (var writer = new ArrowFileWriter(stream, schema))
        {
            await writer.WriteRecordBatchAsync(new RecordBatch(schema, [small, medium, wide], 3));
            await writer.WriteEndAsync();
        }

        var target = Path.Combine(_dir, "decimals.parquet");
        var (code, output) = await PipeRun.RunAsync("-i", source, "-o", $"parquet:{target}", "--no-stats");

        Assert.True(code == 0, output);
        Assert.Equal("1111.11|-2222.22|3333.33", ParquetReadback.Scalar(target, "SELECT string_agg(a::VARCHAR, '|') FROM {file}"));
        Assert.Equal("11111111.11|-22222222.22|33333333.33", ParquetReadback.Scalar(target, "SELECT string_agg(b::VARCHAR, '|') FROM {file}"));
        Assert.Equal("1.0000000001|-2.0000000002|3.0000000003", ParquetReadback.Scalar(target, "SELECT string_agg(c::VARCHAR, '|') FROM {file}"));
    }

    [Theory]
    [InlineData("select [170141183460469231731687303715884105727::HUGEINT] as v", "v")]
    [InlineData("select {'a': 170141183460469231731687303715884105727::HUGEINT} as v", "v")]
    [InlineData("select ['1010'::BIT] as v", "v")]
    [InlineData("select ['a'::ENUM('a', 'b')] as v", "v")]
    [InlineData("select [INTERVAL 1 DAY] as v", "v")]
    [InlineData("select 1 as v, 2 as v", "v")]
    public async Task A_Nested_Value_With_No_Parquet_Form_Is_Refused_Before_The_Target(string query, string column)
    {
        var target = Path.Combine(_dir, "refused.parquet");

        var (code, output) = await PipeRun.RunAsync("-i", "duck::memory:", "-q", query, "-o", $"parquet:{target}", "--no-stats");
        Assert.Equal(1, code);
        Assert.Contains($"'{column}'", Regex.Replace(output, @"\s+", " "));
        Assert.False(File.Exists(target));

        var (dryCode, dryOutput) = await PipeRun.RunAsync("-i", "duck::memory:", "-q", query, "-o", $"parquet:{target}", "--dry-run", "1", "--no-stats");
        Assert.Equal(1, dryCode);
        Assert.Contains($"'{column}'", Regex.Replace(dryOutput, @"\s+", " "));
        Assert.False(File.Exists(target));
    }
}
