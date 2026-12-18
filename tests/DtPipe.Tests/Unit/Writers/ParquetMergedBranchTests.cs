using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>
/// A batch that arrives under another field than the one announced (a <c>--merge</c> branch of another width or unit) goes into
/// the announced column exactly, or is refused naming the column: no value is rounded, cut or dropped.
/// </summary>
public sealed class ParquetMergedBranchTests : IDisposable
{
    private readonly string _path = Path.Combine(Directory.CreateTempSubdirectory("dtpipe-merged-").FullName, "out.parquet");

    public void Dispose()
    {
        try { Directory.Delete(Path.GetDirectoryName(_path)!, recursive: true); } catch { /* best effort */ }
    }

    private async Task WriteAsync(Field announced, Field received, IArrowArray cells)
    {
        await using var writer = new ParquetDataWriter(_path);
        await writer.InitializeAsync([new PipeColumnInfo(announced)]);
        await writer.WriteRecordBatchAsync(new RecordBatch(new Schema([received], null), [cells], cells.Length));
        await writer.CompleteAsync();
    }

    private static Field Of(IArrowType type) => new("v", type, true);

    private static IArrowArray Decimals(int precision, int scale, decimal value)
        => new Decimal128Array.Builder(new Decimal128Type(precision, scale)).Append(value).Build();

    private static ListArray ListOf(IArrowArray values)
        => new(new ListType(new Field("item", values.Data.DataType, true)), 1, new ArrowBuffer.Builder<int>().Append(0).Append(values.Length).Build(), values, ArrowBuffer.Empty);

    private static TimestampArray Moments(TimeUnit unit, long count)
        => new(new TimestampType(unit, (string?)null), new ArrowBuffer.Builder<long>().Append(count).Build(), ArrowBuffer.Empty, 1, 0, 0);

    [Fact]
    public async Task A_Merge_Branch_Of_Another_Nested_Width_Is_Written_Exactly_Or_Refused()
    {
        // A list of decimals of another scale: kept where the announced scale holds it.
        var announced = Of(new ListType(new Decimal128Type(10, 2)));
        var fitting = ListOf(Decimals(12, 3, 1.250m));
        await WriteAsync(announced, Of(fitting.Data.DataType), fitting);
        Assert.Equal("DECIMAL(10,2)[] | [1.25]", ParquetReadback.Typed(_path, "v"));

        var wide = ListOf(Decimals(12, 3, 1.255m));
        await Assert.ThrowsAsync<ArrowValueException>(() => WriteAsync(announced, Of(wide.Data.DataType), wide));

        // A struct of decimals likewise.
        var structure = new StructType([new Field("a", new Decimal128Type(10, 2), true)]);
        var received = new StructType([new Field("a", new Decimal128Type(12, 3), true)]);
        var cells = new StructArray(received, 1, [Decimals(12, 3, 1.250m)], ArrowBuffer.Empty, 0);
        await WriteAsync(Of(structure), Of(received), cells);
        Assert.Equal("STRUCT(a DECIMAL(10,2)) | {'a': 1.25}", ParquetReadback.Typed(_path, "v"));
    }

    [Fact]
    public async Task A_Map_Of_Another_Width_Has_No_Form_To_Be_Rebuilt_Into_And_Is_Refused_By_Its_Type()
    {
        var announced = new MapType(new Field("key", StringType.Default, false), new Field("value", new Decimal128Type(10, 2), true));
        var received = new MapType(new Field("key", StringType.Default, false), new Field("value", new Decimal128Type(12, 3), true));
        var keys = new StringArray.Builder().Append("a").Build();
        var entries = new StructArray(received.KeyValueType, 1, [keys, Decimals(12, 3, 1m)], ArrowBuffer.Empty, 0);
        var cells = new MapArray(received, 1, new ArrowBuffer.Builder<int>().Append(0).Append(1).Build(), entries, ArrowBuffer.Empty, 0);

        var refusal = await Assert.ThrowsAsync<ColumnTypeRefusedException>(() => WriteAsync(Of(announced), Of(received), cells));
        Assert.Equal("v", refusal.Refusals.Single().Received.Name);
    }

    [Theory]
    [InlineData(1_000, true)]
    [InlineData(1_789, false)]
    public async Task A_Moment_Of_A_Finer_Unit_Is_Written_Only_When_The_Column_Keeps_It(long nanoseconds, bool written)
    {
        var announced = Of(new TimestampType(TimeUnit.Microsecond, (string?)null));
        var received = Moments(TimeUnit.Nanosecond, nanoseconds);

        if (written)
        {
            await WriteAsync(announced, Of(received.Data.DataType), received);
            Assert.Equal("TIMESTAMP | 1970-01-01 00:00:00.000001", ParquetReadback.Typed(_path, "v"));
        }
        else
        {
            await Assert.ThrowsAsync<ArrowValueException>(() => WriteAsync(announced, Of(received.Data.DataType), received));
        }
    }

    /// <summary>
    /// Under a parent, a moment of a unit that does not widen into the column's is refused by its type, and the refusal says
    /// which way the unit differs: a finer one, or a coarser one into nanoseconds.
    /// </summary>
    [Theory]
    [InlineData(TimeUnit.Nanosecond, TimeUnit.Microsecond, "finer")]
    [InlineData(TimeUnit.Millisecond, TimeUnit.Second, "finer")]
    [InlineData(TimeUnit.Microsecond, TimeUnit.Nanosecond, "coarser")]
    public async Task A_Moment_Under_A_Parent_Whose_Unit_Does_Not_Widen_Is_Refused_By_Its_Type(TimeUnit received, TimeUnit column, string unit)
    {
        var announced = Of(new ListType(new TimestampType(column, (string?)null)));
        var cells = ListOf(Moments(received, 1_000));

        var refusal = await Assert.ThrowsAsync<ColumnTypeRefusedException>(() => WriteAsync(announced, Of(cells.Data.DataType), cells));
        Assert.Equal($"holds a unit {unit} than the column's, under a parent", refusal.Refusals.Single().Cause);
    }

    [Theory]
    [InlineData(1_000, true)]
    [InlineData(1_789, false)]
    public async Task A_Time_Of_A_Finer_Unit_Is_Written_Only_When_The_Column_Keeps_It(long nanoseconds, bool written)
    {
        var announced = Of(new Time64Type(TimeUnit.Microsecond));
        var type = new Time64Type(TimeUnit.Nanosecond);
        var received = new Time64Array(type, new ArrowBuffer.Builder<long>().Append(nanoseconds).Build(), ArrowBuffer.Empty, 1, 0, 0);

        if (written)
        {
            await WriteAsync(announced, Of(type), received);
            Assert.Equal("TIME | 00:00:00.000001", ParquetReadback.Typed(_path, "v"));
        }
        else
        {
            await Assert.ThrowsAsync<ArrowValueException>(() => WriteAsync(announced, Of(type), received));
        }
    }
}
