using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Tests.Helpers;
using DtPipe.Tests.Shared;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// Each type a source may encode several ways leaves its reader in one form, with the values it came with, and a value
/// that has no exact place there stops the run.
/// </summary>
public class CanonicalFormTests
{
    private static readonly TimestampType Micros = new(TimeUnit.Microsecond, (string?)null);

    private static IArrowArray Halves() => new HalfFloatArray.Builder().Append((Half)1.5).AppendNull().Append((Half)(-2)).Build();

    private static IArrowArray Moments(TimeUnit unit, params long?[] counts)
    {
        var type = new TimestampType(unit, (string?)null);
        var raw = new Int64Array.Builder();
        foreach (var count in counts) raw.Append(count);
        var data = raw.Build().Data;
        return new TimestampArray(new ArrayData(type, data.Length, data.NullCount, 0, data.Buffers));
    }

    private static IArrowArray Times(params long?[] nanoseconds)
    {
        var raw = new Int64Array.Builder();
        foreach (var count in nanoseconds) raw.Append(count);
        var data = raw.Build().Data;
        return new Time64Array(new ArrayData(new Time64Type(TimeUnit.Nanosecond), data.Length, data.NullCount, 0, data.Buffers));
    }

    private static IArrowArray Spans(DurationType type, params long?[] counts)
    {
        var raw = new Int64Array.Builder();
        foreach (var count in counts) raw.Append(count);
        var data = raw.Build().Data;
        return new DurationArray(new ArrayData(type, data.Length, data.NullCount, 0, data.Buffers));
    }

    private static IArrowArray Days(params long?[] milliseconds)
    {
        var raw = new Int64Array.Builder();
        foreach (var count in milliseconds) raw.Append(count);
        var data = raw.Build().Data;
        return new Date64Array(new ArrayData(Date64Type.Default, data.Length, data.NullCount, 0, data.Buffers));
    }

    private static IArrowArray Wide(int precision, int scale, params string?[] values)
    {
        var builder = new Decimal256Array.Builder(new Decimal256Type(precision, scale));
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull();
            else builder.Append(value);
        }
        return builder.Build();
    }

    private static object?[] Read(Field field, IArrowArray column, out Field form)
    {
        var schema = new Schema([field], null);
        var canonical = new CanonicalForm(schema);
        using var batch = canonical.Read(new RecordBatch(schema, [column], column.Length));
        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        var read = form = canonical.Schema.GetFieldByIndex(0);
        return Enumerable.Range(0, batch.Length).Select(row => ArrowTypeMapper.GetValueForField(batch.Column(0), read, row)).ToArray();
    }

    public static TheoryData<string, IArrowArray, IArrowType, object?[]> Forms()
    {
        var day = new DateOnly(2024, 1, 2);
        var date = new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Unspecified);
        var seconds = new DateTimeOffset(date, TimeSpan.Zero).ToUnixTimeSeconds();
        var narrow = new Decimal32Array.Builder(new Decimal32Type(9, 2)).Append(1.25m).AppendNull().Append(-3m).Build();
        var ends = new Int32Array.Builder().Append(2).Append(3).Build();
        return new()
        {
            { "large text", new LargeStringArray.Builder().Append("é").AppendNull().Append("").Build(), StringType.Default, ["é", null, ""] },
            { "view text", new StringViewArray.Builder().Append("a text past twelve bytes").AppendNull().Append("s").Build(), StringType.Default, ["a text past twelve bytes", null, "s"] },
            { "half float", Halves(), FloatType.Default, [1.5f, null, -2f] },
            { "date in milliseconds", Days(19_724L * 86_400_000, null, -86_400_000), Date32Type.Default, [day, null, new DateOnly(1969, 12, 31)] },
            { "seconds", Moments(TimeUnit.Second, seconds, null), Micros, [date, null] },
            { "milliseconds", Moments(TimeUnit.Millisecond, seconds * 1_000 + 7, null), Micros, [date.AddMilliseconds(7), null] },
            { "nanoseconds", Moments(TimeUnit.Nanosecond, seconds * 1_000_000_000 + 7_000, null, -1_000), Micros, [date.AddMicroseconds(7), null, DateTime.UnixEpoch.AddMicroseconds(-1)] },
            { "time in seconds", new Time32Array.Builder(new Time32Type(TimeUnit.Second)).Append(7).AppendNull().Build(), new Time64Type(TimeUnit.Microsecond), [new TimeOnly(0, 0, 7), null] },
            { "time in milliseconds", new Time32Array.Builder(new Time32Type(TimeUnit.Millisecond)).Append(7).AppendNull().Build(), new Time64Type(TimeUnit.Microsecond), [new TimeOnly(0, 0, 0, 7), null] },
            { "time in nanoseconds", Times(7_000, null, 0), new Time64Type(TimeUnit.Microsecond), [new TimeOnly(70), null, TimeOnly.MinValue] },
            { "duration in seconds", Spans(DurationType.Second, -90, null), DurationType.Microsecond, [TimeSpan.FromSeconds(-90), null] },
            { "duration in milliseconds", Spans(DurationType.Millisecond, 7, null), DurationType.Microsecond, [TimeSpan.FromMilliseconds(7), null] },
            { "duration in nanoseconds", Spans(DurationType.Nanosecond, -7_000, null), DurationType.Microsecond, [TimeSpan.FromMicroseconds(-7), null] },
            { "narrow decimal", narrow, new Decimal128Type(9, 2), [1.25m, null, -3m] },
            { "wide storage", Wide(20, 2, "1.25", null, "-3.00"), new Decimal128Type(20, 2), [1.25m, null, -3m] },
            { "wide decimal", Wide(50, 2, "1.25", null), new Decimal128Type(38, 18), [1.25m, null] },
            { "dictionary", new DictionaryArray(new DictionaryType(Int32Type.Default, StringType.Default, false), new Int32Array.Builder().Append(1).AppendNull().Append(0).Build(), new StringArray.Builder().Append("x").Append("y").Build()), StringType.Default, ["y", null, "x"] },
            { "runs", new RunEndEncodedArray(ends, new StringArray.Builder().Append("x").AppendNull().Build()), StringType.Default, ["x", "x", null] },
        };
    }

    [Theory]
    [MemberData(nameof(Forms))]
    public void Every_Encoding_Reads_Under_One_Form(string name, IArrowArray column, IArrowType expected, object?[] values)
    {
        var read = Read(new Field(name, column.Data.DataType, true), column, out var form);
        Assert.True(ArrowTypeEquality.Same(expected, form.DataType), ArrowTypeMap.Spell(form.DataType));
        Assert.Equal(values, read);
    }

    /// <summary>A slice reads its own rows, not those of the array it was cut from.</summary>
    [Theory]
    [MemberData(nameof(Forms))]
    public void A_Slice_Reads_Its_Own_Rows(string name, IArrowArray column, IArrowType expected, object?[] values)
    {
        if (column is RunEndEncodedArray) return;
        var slice = ArrowArrayFactory.Slice(column, 1, column.Length - 1);
        Assert.Equal(values[1..], Read(new Field(name, column.Data.DataType, true), slice, out var form));
        Assert.True(ArrowTypeEquality.Same(expected, form.DataType));
    }

    /// <summary>A null list of a fixed size covers elements the source may hold values under: they are not judged.</summary>
    [Fact]
    public void A_Fixed_Size_List_Becomes_A_List_And_Drops_What_Its_Nulls_Cover()
    {
        var counts = Moments(TimeUnit.Nanosecond, 1_000, 2_000, 1, 1, 3_000, null);
        var type = new FixedSizeListType(new Field("item", counts.Data.DataType, true), 2);
        var column = new FixedSizeListArray(type, 3, counts, new ArrowBuffer(new byte[] { 0b101 }), 1);

        var read = Read(new Field("v", type, true), column, out var form);

        Assert.True(ArrowTypeEquality.Same(new ListType(new Field("item", Micros, true)), form.DataType));
        Assert.Null(read[1]);
        Assert.Equal([DateTime.UnixEpoch.AddMicroseconds(1), DateTime.UnixEpoch.AddMicroseconds(2)], Assert.IsAssignableFrom<System.Collections.IEnumerable>(read[0]).Cast<object?>());
        Assert.Equal([DateTime.UnixEpoch.AddMicroseconds(3), null], Assert.IsAssignableFrom<System.Collections.IEnumerable>(read[2]).Cast<object?>());
    }

    public static TheoryData<string, IArrowArray> Refused() => new()
    {
        { "digits below the microsecond", Moments(TimeUnit.Nanosecond, 1_000, 1_001) },
        { "digits below the microsecond, before 1970", Moments(TimeUnit.Nanosecond, 1_000, -1) },
        { "a time with digits below the microsecond", Times(1_000, 1_001) },
        { "a duration with digits below the microsecond", Spans(DurationType.Nanosecond, 1_000, -1_001) },
        { "a duration past the range", Spans(DurationType.Second, 0, long.MaxValue / 1_000) },
        { "seconds past the range", Moments(TimeUnit.Second, 0, long.MaxValue / 1_000) },
        { "a time of day", Days(0, 1) },
        { "a decimal past the default width", Wide(50, 2, "1.00", "123456789012345678901234567890.00") },
        { "a decimal with more than eighteen decimals", Wide(50, 20, "1.00000000000000000000", "0.00000000000000000001") },
    };

    [Theory]
    [MemberData(nameof(Refused))]
    public void A_Value_With_No_Exact_Place_Is_Refused_By_Its_Column_And_Record(string name, IArrowArray column)
    {
        var refusal = Assert.Throws<ColumnValueRefusedException>(() => Read(new Field(name, column.Data.DataType, true), column, out _));
        Assert.Equal(name, refusal.Column);
        Assert.Contains("Record 2", refusal.Message);
    }

    [Fact]
    public void A_Column_Already_In_Its_Form_Keeps_Its_Buffers_And_The_Pool_Ends_Empty()
    {
        var pool = new TrackingMemoryPool();
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("t", LargeStringType.Default, true)], null);
        var ids = new Int64Array.Builder().Append(1).Append(2).Build(pool);
        var batch = new RecordBatch(schema, [ids, new LargeStringArray.Builder().Append("a").Append("b").Build(pool)], 2);

        using (var read = new CanonicalForm(schema).Read(batch))
        {
            Assert.Equal(2L, ((Int64Array)read.Column(0)).GetValue(1));
            Assert.Equal("b", ((StringArray)read.Column(1)).GetString(1));
        }

        Assert.Equal(0, pool.ActiveAllocations);
    }
}
