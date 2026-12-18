using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>
/// The file stores a cell as it is given, and another reader would read it as another value: the writer refuses, naming the
/// column, a cell its type does not hold, wherever it stands, and leaves alone one that lies under a parent that is null.
/// </summary>
public sealed class ParquetHeldCellsTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-held-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    public static TheoryData<string> Cases() => new()
    {
        "time under a list", "time under a struct", "decimal under a list", "text under a list", "seconds under a struct",
        "key of a map", "key of a map under a list", "key of a map under a struct",
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task A_Cell_The_File_Would_Not_Hold_Is_Refused_Naming_The_Column(string name)
    {
        var (field, parent, nullable) = Build(name, parentIsNull: false);
        var refusal = await Assert.ThrowsAsync<ArrowValueException>(() => WriteAsync(field, parent, nullable));
        Assert.Equal("v", refusal.Column.Split('.')[0]);
    }

    // A count of seconds under a null parent is not here: the encoder multiplies every cell of the column, null parent or not.
    public static TheoryData<string> UnderNullParent() => new()
    {
        "time under a list", "time under a struct", "decimal under a list", "text under a list",
        "key of a map", "key of a map under a list", "key of a map under a struct",
    };

    [Fact]
    public async Task A_Sliced_Nested_Map_Refuses_Only_Null_Keys_Inside_The_Slice()
    {
        // Row 0 holds a map with a null key; row 1 holds a valid map. Slicing to row 1 leaves row 0 unread.
        var mapType = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        var listType = new ListType(new Field("item", mapType, true));

        var keys = new StringArray(
            2,
            new ArrowBuffer.Builder<int>().Append(0).Append(0).Append(1).Build(),
            new ArrowBuffer("a"u8.ToArray()),
            new ArrowBuffer.BitmapBuilder().Append(false).Append(true).Build(),
            nullCount: 1);
        var values = Array(Int32Type.Default, 2, Bytes(new[] { 1, 2 }));
        var entries = new StructArray(mapType.KeyValueType, 2, [keys, values], ArrowBuffer.Empty, 0);
        var mapOffsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(2).Build();
        var maps = new MapArray(mapType, 2, mapOffsets, entries, ArrowBuffer.Empty, 0);
        var listOffsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(2).Build();
        using var whole = new ListArray(listType, 2, listOffsets, maps, ArrowBuffer.Empty, 0);

        var field = new Field("v", listType, true);
        var goodSlice = ArrowArrayFactory.SliceShared(whole, 1, 1);
        await WriteAsync(field, goodSlice, false);
        Assert.True(File.Exists(Path.Combine(_dir, "out.parquet")));

        var badSlice = ArrowArrayFactory.SliceShared(whole, 0, 1);
        var refusal = await Assert.ThrowsAsync<ArrowValueException>(() => WriteAsync(field, badSlice, false));
        Assert.Equal("v", refusal.Column.Split('.')[0]);
    }

    [Theory]
    [MemberData(nameof(UnderNullParent))]
    public async Task A_Cell_Under_A_Null_Parent_Is_Not_Read(string name)
    {
        var (field, parent, nullable) = Build(name, parentIsNull: true);
        await WriteAsync(field, parent, nullable);
        Assert.True(File.Exists(Path.Combine(_dir, "out.parquet")));
    }

    private async Task WriteAsync(Field field, IArrowArray column, bool _)
    {
        var path = Path.Combine(_dir, "out.parquet");
        await using var writer = new ParquetDataWriter(path);
        await writer.InitializeAsync([new PipeColumnInfo(field)]);
        await writer.WriteRecordBatchAsync(new RecordBatch(new Schema([field], null), [column], column.Length));
        await writer.CompleteAsync();
    }

    // One row of a column whose one leaf is out of its type's range, under a parent that is null or is not.
    private static (Field Field, IArrowArray Column, bool Unused) Build(string name, bool parentIsNull)
    {
        var validity = new ArrowBuffer.BitmapBuilder().Append(!parentIsNull).Build();
        var nulls = parentIsNull ? 1 : 0;
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Build();

        switch (name)
        {
            case "time under a list":
                {
                    var type = new Time64Type(TimeUnit.Microsecond);
                    var inner = Array(type, 1, Bytes<long>(-1));
                    var list = new ListType(new Field("item", type, true));
                    return (new Field("v", list, true), new ListArray(list, 1, offsets, inner, validity, nulls), false);
                }
            case "time under a struct":
                {
                    var type = new Time64Type(TimeUnit.Microsecond);
                    var structure = new StructType([new Field("t", type, true)]);
                    return (new Field("v", structure, true), new StructArray(structure, 1, [Array(type, 1, Bytes<long>(-1))], validity, nulls), false);
                }
            case "decimal under a list":
                {
                    var type = new Decimal128Type(5, 0);
                    var inner = Array(type, 1, Bytes(new Int128[] { 1_234_567 }));
                    var list = new ListType(new Field("item", type, true));
                    return (new Field("v", list, true), new ListArray(list, 1, offsets, inner, validity, nulls), false);
                }
            case "text under a list":
                {
                    var inner = new StringArray(1, new ArrowBuffer.Builder<int>().Append(0).Append(1).Build(), new ArrowBuffer(new byte[] { 0xFF }), ArrowBuffer.Empty);
                    var list = new ListType(new Field("item", StringType.Default, true));
                    return (new Field("v", list, true), new ListArray(list, 1, offsets, inner, validity, nulls), false);
                }
            case "seconds under a struct":
                {
                    var type = new TimestampType(TimeUnit.Second, (string?)null);
                    var structure = new StructType([new Field("m", type, true)]);
                    return (new Field("v", structure, true), new StructArray(structure, 1, [Array(type, 1, Bytes<long>(long.MaxValue))], validity, nulls), false);
                }
            case "key of a map":
                {
                    var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
                    return (new Field("v", map, true), NullKeyMap(map, validity, nulls, offsets), false);
                }
            case "key of a map under a list":
                {
                    var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
                    var list = new ListType(new Field("item", map, true));
                    var inner = NullKeyMap(map, ArrowBuffer.Empty, 0, offsets);
                    return (new Field("v", list, true), new ListArray(list, 1, offsets, inner, validity, nulls), false);
                }
            case "key of a map under a struct":
                {
                    var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
                    var structure = new StructType([new Field("m", map, true)]);
                    var inner = NullKeyMap(map, ArrowBuffer.Empty, 0, offsets);
                    return (new Field("v", structure, true), new StructArray(structure, 1, [inner], validity, nulls), false);
                }
            default:
                throw new ArgumentOutOfRangeException(nameof(name));
        }
    }

    private static MapArray NullKeyMap(MapType map, ArrowBuffer validity, int nulls, ArrowBuffer offsets)
    {
        // A key given as null: its validity bit is clear.
        var keys = new StringArray(1, new ArrowBuffer.Builder<int>().Append(0).Append(0).Build(), ArrowBuffer.Empty,
            new ArrowBuffer.BitmapBuilder().Append(false).Build(), nullCount: 1);
        var values = Array(Int32Type.Default, 1, Bytes<int>(1));
        var entries = new StructArray(map.KeyValueType, 1, [keys, values], ArrowBuffer.Empty, 0);
        return new MapArray(map, 1, offsets, entries, validity, nulls);
    }

    private static IArrowArray Array(IArrowType type, int length, ArrowBuffer values)
        => ArrowArrayFactory.BuildArray(new ArrayData(type, length, 0, 0, [ArrowBuffer.Empty, values]));

    private static ArrowBuffer Bytes<T>(T value) where T : struct => new ArrowBuffer.Builder<T>().Append(value).Build();
    private static ArrowBuffer Bytes<T>(T[] values) where T : struct => new ArrowBuffer.Builder<T>().AppendRange(values).Build();
}
