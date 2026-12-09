using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Tests.Helpers;
using DtPipe.Tests.Shared;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// A gathered row is the source's row at the same position, for every type the gather copies, and a type
/// it does not copy is refused by name. The positions repeat a row, run out of order and take a null.
/// </summary>
public class ArrowTakeTests
{
    private static readonly int[] Positions = [1, 0, 0, -1, 1];

    public static TheoryData<string> CatalogueCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.All) names.Add(@case.Name);
        return names;
    }

    public static TheoryData<string> ReadingCases()
    {
        var names = new TheoryData<string>();
        foreach (var reading in ArrowTypeCases.Readings) names.Add(reading.Name);
        return names;
    }

    [Theory]
    [MemberData(nameof(CatalogueCases))]
    public void Take_OfEveryCatalogueCase_ReadsAsTheSourceAtTheSamePositions_OrIsRefusedByName(string name)
    {
        var @case = ArrowTypeCases.Named(name);
        using var source = @case.Build();
        var type = source.Data.DataType;

        if (!ArrowTake.CanTake(type))
        {
            var refused = () => ArrowTake.Take(source, Positions);
            refused.Should().Throw<NotSupportedException>().WithMessage($"*{type.Name}*");
            return;
        }

        using var taken = ArrowTake.Take(source, Positions);
        taken.Data.DataType.Should().BeSameAs(type);
        taken.Length.Should().Be(Positions.Length);
        AssertMatchesSchema(@case.Field, taken);

        for (int k = 0; k < Positions.Length; k++)
        {
            int p = Positions[k];
            taken.IsNull(k).Should().Be(p < 0 || source.IsNull(p), $"row {k} takes position {p}");
            if (ArrowTypeMap.HasValueReading(type))
                Read(taken, @case.Field, k).Should().Be(p < 0 ? "null" : Read(source, @case.Field, p), $"row {k} takes position {p}");
            if (IsStoredInPlace(type))
                StoredValues.Stored(taken, k).Should().Be(p < 0 ? "null" : StoredValues.Stored(source, p), $"row {k} takes position {p}");
        }
    }

    /// <summary>
    /// Sliced and nested columns, compared with the values written out for them by hand: a slice that
    /// starts on a valid row reaches the offset of a list, a fixed-size list, a struct's children and a
    /// dictionary's indices.
    /// </summary>
    [Theory]
    [MemberData(nameof(ReadingCases))]
    public void Take_OfASlicedOrNestedColumn_ReadsAsItsExpectedValues(string name)
    {
        var reading = ArrowTypeCases.Readings.Single(r => r.Name == name);
        using var column = reading.Column();
        int last = column.Length - 1;
        int[] positions = [last, 0, -1, 0];

        using var taken = ArrowTake.Take(column, positions);

        var cells = Enumerable.Range(0, positions.Length)
            .Select(k => ConformanceValue.Of(ArrowTypeMap.GetValue(taken, k, reading.Field)));
        cells.Should().Equal(reading.Expected[last], reading.Expected[0], "null", reading.Expected[0]);
        if (reading.Field is not null) AssertMatchesSchema(reading.Field, taken);
    }

    public static TheoryData<string> SlicedCases() => new() { "bool", "int32", "utf8", "binary" };

    /// <summary>
    /// A column sliced at an offset that is not a multiple of 8 reads at the same positions after the gather:
    /// the validity and a boolean's values are bitmaps, read bit by bit from the offset, and utf8 and binary
    /// rows are read through offsets that do not start at zero.
    /// </summary>
    [Theory]
    [MemberData(nameof(SlicedCases))]
    public void Take_OfAColumnSlicedOffAByteBoundary_ReadsAsTheSliceAtTheSamePositions(string name)
    {
        var (whole, field) = TenRows(name);
        using var _ = whole;
        using var source = Apache.Arrow.ArrowArrayFactory.Slice(whole, 3, 7);
        int[] positions = [4, 0, 0, -1, 6, 1, 5];

        using var taken = ArrowTake.Take(source, positions);

        AssertMatchesSchema(field, taken);
        Enumerable.Range(0, positions.Length).Select(k => Read(taken, field, k)).Should().Equal(
            positions.Select(p => p < 0 ? "null" : Read(source, field, p)));
        taken.NullCount.Should().Be(positions.Count(p => p < 0 || source.IsNull(p)));
    }

    // Ten rows of a type, every fourth one null, the others distinct from their neighbours.
    private static (IArrowArray Array, Field Field) TenRows(string name)
    {
        IArrowArray array;
        switch (name)
        {
            case "bool":
                {
                    var b = new BooleanArray.Builder();
                    for (int i = 0; i < 10; i++) { if (i % 4 == 3) b.AppendNull(); else b.Append(i % 3 == 0); }
                    array = b.Build();
                    break;
                }
            case "int32":
                {
                    var b = new Int32Array.Builder();
                    for (int i = 0; i < 10; i++) { if (i % 4 == 3) b.AppendNull(); else b.Append(i * 11 - 40); }
                    array = b.Build();
                    break;
                }
            case "utf8":
                {
                    var b = new StringArray.Builder();
                    for (int i = 0; i < 10; i++) { if (i % 4 == 3) b.AppendNull(); else b.Append(i % 2 == 0 ? $"é{i}日本" : ""); }
                    array = b.Build();
                    break;
                }
            default:
                {
                    var b = new BinaryArray.Builder();
                    for (int i = 0; i < 10; i++) { if (i % 4 == 3) b.AppendNull(); else b.Append(Enumerable.Range(0, i).Select(j => (byte)(i * 16 + j)).ToArray()); }
                    array = b.Build();
                    break;
                }
        }
        return (array, new Field("v", array.Data.DataType, true));
    }

    /// <summary>
    /// Nanoseconds and decimals wider than <see cref="decimal"/> come out byte for byte, from a column sliced
    /// so its offset is not zero.
    /// </summary>
    [Theory]
    [InlineData("timestamp[ns]")]
    [InlineData("decimal128(38,0)")]
    [InlineData("decimal256(76,0)")]
    public void Take_KeepsTheBytesAValueIsStoredAs(string typeName)
    {
        using var whole = StoredValues.Column(StoredValues.Named(typeName), 8);
        using var source = Apache.Arrow.ArrowArrayFactory.Slice(whole, 1, 7);
        int[] positions = [3, 0, 2, 3, -1, 6];

        using var taken = ArrowTake.Take(source, positions);

        Enumerable.Range(0, positions.Length).Select(k => StoredValues.Stored(taken, k)).Should().Equal(
            positions.Select(p => p < 0 ? "null" : StoredValues.Stored(source, p)));
        taken.NullCount.Should().Be(positions.Count(p => p < 0 || source.IsNull(p)));
    }

    [Fact]
    public void Take_OfADictionary_SharesItsValues_WhichOutliveTheSource()
    {
        var pool = new TrackingMemoryPool();
        var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
        var source = new DictionaryArray(type,
            new Int32Array.Builder().Append(1).AppendNull().Append(0).Build(pool),
            new StringArray.Builder().Append("é").Append("日本").Build(pool));

        var taken = (DictionaryArray)ArrowTake.Take(source, [2, 0, 1, -1], pool);
        source.Dispose();

        pool.ActiveAllocations.Should().BeGreaterThan(0, "the result holds the dictionary's values");
        var words = (StringArray)taken.Dictionary;
        var codes = (Int32Array)taken.Indices;
        Enumerable.Range(0, taken.Length).Select(k => codes.IsNull(k) ? null : words.GetString(codes.GetValue(k)!.Value))
            .Should().Equal("é", "日本", null, null);

        taken.Dispose();
        pool.ActiveAllocations.Should().Be(0);
    }

    [Fact]
    public void Take_OfANestedColumn_OwnsNewBuffers_AndThePoolEndsAtZero()
    {
        var pool = new TrackingMemoryPool();
        var element = new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);
        var children = new StructArray(element, 3,
            [new Int32Array.Builder().Append(1).Append(2).Append(3).Build(pool), new StringArray.Builder().Append("x").AppendNull().Append("z").Build(pool)],
            ArrowBuffer.Empty, 0);
        var listType = new ListType(new Field("item", element, true));
        var source = new ListArray(listType, 2, new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(3).Build(pool), children, ArrowBuffer.Empty, 0, 0);
        var field = new Field("v", listType, true);

        var taken = ArrowTake.Take(source, [1, 1, 0], pool);
        source.Dispose();

        Enumerable.Range(0, taken.Length).Select(k => ConformanceValue.Of(ArrowTypeMap.GetValue(taken, k, field))).Should().Equal(
            "[{a=Int32:2,b=null},{a=Int32:3,b=String:z}]",
            "[{a=Int32:2,b=null},{a=Int32:3,b=String:z}]",
            "[{a=Int32:1,b=String:x}]");

        taken.Dispose();
        pool.ActiveAllocations.Should().Be(0);
    }

    [Fact]
    public void Take_OfABatch_DisposesTheColumnsItGathered_WhenALaterColumnIsRefused()
    {
        var pool = new TrackingMemoryPool();
        var refusedType = new LargeStringType();
        using var batch = new RecordBatch(
            new Schema([new Field("id", Int32Type.Default, true), new Field("text", refusedType, true)], null),
            [new Int32Array.Builder().Append(1).Append(2).Build(pool), new LargeStringArray.Builder().Append("a").Append("b").Build(pool)],
            2);
        long held = pool.ActiveAllocations;

        var refused = () => ArrowTake.Take(batch, [1, 0], pool);

        refused.Should().Throw<NotSupportedException>().WithMessage($"*{refusedType.Name}*");
        pool.ActiveAllocations.Should().Be(held, "the id column gathered first is disposed");
    }

    /// <summary>A source of no rows may carry no offsets: nothing is read from it, and each position takes a null.</summary>
    [Fact]
    public void Take_FromASourceOfNoRows_TakesOnlyNulls()
    {
        var empty = new ArrayData(StringType.Default, 0, 0, 0, [ArrowBuffer.Empty, ArrowBuffer.Empty, ArrowBuffer.Empty]);
        using var source = new StringArray(empty);

        using var nulls = (StringArray)ArrowTake.Take(source, [-1, -1]);
        using var none = ArrowTake.Take(source, []);

        nulls.Length.Should().Be(2);
        nulls.NullCount.Should().Be(2);
        none.Length.Should().Be(0);
    }

    [Fact]
    public void Take_RefusesAPositionPastTheEnd()
    {
        using var source = new Int32Array.Builder().Append(1).Append(2).Build();

        var past = () => ArrowTake.Take(source, [0, 2]);

        past.Should().Throw<ArgumentOutOfRangeException>();
    }

    private static string Read(IArrowArray array, Field field, int row)
        => ConformanceValue.Of(ArrowTypeMap.GetValue(array, row, field));

    private static bool IsStoredInPlace(IArrowType type)
        => type is FixedWidthType and not BooleanType and not DictionaryType;

    private static void AssertMatchesSchema(Field field, IArrowArray column)
    {
        var batch = new RecordBatch(new Schema([field], null), [column], column.Length);
        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
    }
}
