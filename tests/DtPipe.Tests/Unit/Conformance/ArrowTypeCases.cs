using System.Globalization;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Scalars;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using TimeUnit = Apache.Arrow.Types.TimeUnit;

namespace DtPipe.Tests.Unit.Conformance;

/// <summary>
/// One column of one Arrow type, as the write face feeds it to a writer: a value, then a null where
/// the type has one. Reached through an IPC file, so a case holds any type a reader could hand over.
/// </summary>
internal sealed record ArrowTypeCase(string Name, Field Field, Func<IArrowArray> Build)
{
    public ArrowTypeId TypeId => Field.DataType.TypeId;

    public void WriteIpc(string path)
    {
        var column = Build();
        using var batch = new RecordBatch(new Schema([Field], null), [column], column.Length);
        using var stream = File.Create(path);
        using var writer = new ArrowFileWriter(stream, batch.Schema);
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }
}

/// <summary>
/// A column read cell by cell against what each cell must read as, spelled by
/// <c>ConformanceValue.Of</c>. The column is <paramref name="Build"/> sliced from
/// <paramref name="Offset"/>; a null <paramref name="Field"/> reads it as a caller with no field does.
/// </summary>
internal sealed record ArrowTypeReading(string Name, Field? Field, Func<IArrowArray> Build, int Offset, string[] Expected)
{
    public IArrowArray Column()
    {
        var whole = Build();
        return Offset == 0 ? whole : ArrowArrayFactory.Slice(whole, Offset, whole.Length - Offset);
    }
}

/// <summary>
/// One case per Arrow type. Apache.Arrow.Serialization.Tests compiles this file too, to read every case
/// through the compiled value reader, so it names nothing of DtPipe.
/// </summary>
internal static class ArrowTypeCases
{
    private const string Column = "v";
    private static readonly Guid Uuid = Guid.Parse("6f9619ff-8b86-d011-b42d-00c04fc964ff");
    private static readonly DateTimeOffset Instant = new(2024, 1, 2, 3, 4, 5, 123, 456, TimeSpan.Zero);
    private static readonly DateOnly Date = new(2024, 1, 2);

    /// <summary>More digits than a double keeps, and more decimals than DuckDB's default DECIMAL.</summary>
    private const decimal WideDecimal = 12345678901234567.891m;

    /// <summary>More digits than a 64-bit integer keeps, and as many as a <see cref="decimal"/> always does.</summary>
    private static readonly Int128 Digits28 = (Int128)1234567890123456789012345678m;

    private static readonly TimeOnly Time = new(10, 11, 12, 123, 456);
    private static readonly StructType StructOfInt = new([new Field("item", new StructType([new Field("a", Int32Type.Default, true)]), true)]);
    private static readonly StructType StructType = new([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);
    private static readonly MapType MapOfString = new(StringType.Default, Int32Type.Default, nullable: true);

    /// <summary>
    /// Identifiers with no case, and why. Anything else without one fails the write face, so a type a
    /// new Apache.Arrow adds is answered for rather than met at run time.
    /// </summary>
    public static readonly IReadOnlyDictionary<ArrowTypeId, string> NoCase = new Dictionary<ArrowTypeId, string>
    {
        [ArrowTypeId.RecordBatch] = "the identifier of a batch, never of a column",
        [ArrowTypeId.Extension] = "Apache.Arrow reads a registered extension type by its storage: the cases of a field's metadata stand for it",
    };

    private static Field F(IArrowType type, params (string Key, string Value)[] metadata)
        => new(Column, type, true, metadata.Length == 0 ? null : metadata.Select(m => KeyValuePair.Create(m.Key, m.Value)));

    private static Field Logical(ArrowTypeResult logical) => ArrowTypeMap.GetField(Column, logical);

    public static readonly ArrowTypeCase[] All =
    [
        new("null", F(NullType.Default), () => new NullArray(2)),
        new("bool", F(BooleanType.Default), () => new BooleanArray.Builder().Append(true).AppendNull().Build()),
        new("bool8", F(Int8Type.Default, ("ARROW:extension:name", "arrow.bool8")), () => new Int8Array.Builder().Append(1).AppendNull().Build()),
        new("int8", F(Int8Type.Default), () => new Int8Array.Builder().Append(-5).AppendNull().Build()),
        new("int16", F(Int16Type.Default), () => new Int16Array.Builder().Append(-300).AppendNull().Build()),
        new("int32", F(Int32Type.Default), () => new Int32Array.Builder().Append(-70000).AppendNull().Build()),
        new("int64", F(Int64Type.Default), () => new Int64Array.Builder().Append(-5000000000).AppendNull().Build()),
        new("uint8", F(UInt8Type.Default), () => new UInt8Array.Builder().Append(200).AppendNull().Build()),
        new("uint16", F(UInt16Type.Default), () => new UInt16Array.Builder().Append(60000).AppendNull().Build()),
        new("uint32", F(UInt32Type.Default), () => new UInt32Array.Builder().Append(4000000000).AppendNull().Build()),
        new("uint64", F(UInt64Type.Default), () => new UInt64Array.Builder().Append(18000000000000000000).AppendNull().Build()),
        new("int128", Logical(ArrowTypeMap.GetLogicalType(typeof(Int128))), () => Fixed(16, ArrowOpaqueCodec.Encode(Digits28))),
        new("int128-min", Logical(ArrowTypeMap.GetLogicalType(typeof(Int128))), () => Fixed(16, ArrowOpaqueCodec.Encode(Int128.MinValue))),
        new("uint128", Logical(ArrowTypeMap.GetLogicalType(typeof(UInt128))), () => Fixed(16, ArrowOpaqueCodec.Encode(UInt128.MaxValue))),
        new("halffloat", F(HalfFloatType.Default), () => new HalfFloatArray.Builder().Append((Half)1.5).AppendNull().Build()),
        new("float", F(FloatType.Default), () => new FloatArray.Builder().Append(1.5f).AppendNull().Build()),
        new("double", F(DoubleType.Default), () => new DoubleArray.Builder().Append(1.5).AppendNull().Build()),
        new("double-nan", F(DoubleType.Default), () => new DoubleArray.Builder().Append(double.NaN).AppendNull().Build()),
        new("double-inf", F(DoubleType.Default), () => new DoubleArray.Builder().Append(double.PositiveInfinity).AppendNull().Build()),
        new("double-shortest", F(DoubleType.Default), () => new DoubleArray.Builder().Append(0.1).AppendNull().Build()),
        new("float-shortest", F(FloatType.Default), () => new FloatArray.Builder().Append(0.1f).AppendNull().Build()),
        new("decimal32", F(new Decimal32Type(9, 2)), () => new Decimal32Array.Builder(new Decimal32Type(9, 2)).Append(4.29m).AppendNull().Build()),
        new("decimal64", F(new Decimal64Type(18, 2)), () => new Decimal64Array.Builder(new Decimal64Type(18, 2)).Append(4.29m).AppendNull().Build()),
        new("decimal128(10,2)", F(new Decimal128Type(10, 2)), () => new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(4.29m).AppendNull().Build()),
        new("decimal128(38,18)", F(new Decimal128Type(38, 18)), () => new Decimal128Array.Builder(new Decimal128Type(38, 18)).Append(4.29m).AppendNull().Build()),
        new("decimal-undeclared", Logical(ArrowTypeMap.DefaultDecimal), () => new Decimal128Array.Builder(ArrowTypeMap.DefaultDecimalType).Append(4.29m).AppendNull().Build()),
        new("decimal128-wide", F(new Decimal128Type(38, 18)), () => new Decimal128Array.Builder(new Decimal128Type(38, 18)).Append(WideDecimal).AppendNull().Build()),
        new("decimal-undeclared-wide", Logical(ArrowTypeMap.DefaultDecimal), () => new Decimal128Array.Builder(ArrowTypeMap.DefaultDecimalType).Append(WideDecimal).AppendNull().Build()),
        new("decimal-undeclared-fraction", Logical(ArrowTypeMap.DefaultDecimal), () => new Decimal128Array.Builder(ArrowTypeMap.DefaultDecimalType).Append(1.23456m).AppendNull().Build()),
        new("decimal256", F(new Decimal256Type(50, 10)), () => new Decimal256Array.Builder(new Decimal256Type(50, 10)).Append(4.29m).AppendNull().Build()),
        new("string", F(StringType.Default), () => new StringArray.Builder().Append("héllo").AppendNull().Build()),
        new("largestring", F(LargeStringType.Default), () => new LargeStringArray.Builder().Append("héllo").AppendNull().Build()),
        new("stringview", F(StringViewType.Default), () => new StringViewArray.Builder().Append("héllo").AppendNull().Build()),
        new("binary", F(BinaryType.Default), () => new BinaryArray.Builder().Append("abc"u8).AppendNull().Build()),
        new("largebinary", F(LargeBinaryType.Default), () => new LargeBinaryArray.Builder().Append("abc"u8).AppendNull().Build()),
        new("binaryview", F(BinaryViewType.Default), () => new BinaryViewArray.Builder().Append("abc"u8).AppendNull().Build()),
        new("fixedbinary(8)", F(new FixedSizeBinaryType(8)), () => Fixed(8, "abcdefgh"u8.ToArray())),
        new("uuid", Logical(ArrowTypeMap.GetLogicalType(typeof(Guid))), () => Fixed(16, ArrowTypeMap.ToArrowUuidBytes(Uuid))),
        new("date32", F(Date32Type.Default), () => new Date32Array.Builder().Append(Date).AppendNull().Build()),
        new("date64", F(Date64Type.Default), () => new Date64Array.Builder().Append(Date).AppendNull().Build()),
        new("time32(ms)", F(new Time32Type(TimeUnit.Millisecond)), () => new Time32Array.Builder(new Time32Type(TimeUnit.Millisecond)).Append(new TimeOnly(10, 11, 12, 123)).AppendNull().Build()),
        new("time64(us)", F(new Time64Type(TimeUnit.Microsecond)), () => new Time64Array.Builder(new Time64Type(TimeUnit.Microsecond)).Append(Time).AppendNull().Build()),
        new("timestamp(s)", F(new TimestampType(TimeUnit.Second, (string?)null)), () => Timestamp(new TimestampType(TimeUnit.Second, (string?)null))),
        new("timestamp(us)", F(new TimestampType(TimeUnit.Microsecond, (string?)null)), () => Timestamp(new TimestampType(TimeUnit.Microsecond, (string?)null))),
        new("timestamp(ns)", F(new TimestampType(TimeUnit.Nanosecond, (string?)null)), () => Timestamp(new TimestampType(TimeUnit.Nanosecond, (string?)null))),
        new("timestamp(us,UTC)", F(new TimestampType(TimeUnit.Microsecond, "UTC")), () => Timestamp(new TimestampType(TimeUnit.Microsecond, "UTC"))),
        new("timestamp(us,Asia/Tokyo)", F(new TimestampType(TimeUnit.Microsecond, "Asia/Tokyo")), () => Timestamp(new TimestampType(TimeUnit.Microsecond, "Asia/Tokyo"))),
        new("duration(us)", F(DurationType.Microsecond), () => new DurationArray.Builder(DurationType.Microsecond).Append(TimeSpan.FromSeconds(90)).AppendNull().Build()),
        new("interval(ym)", F(IntervalType.YearMonth), () => new YearMonthIntervalArray.Builder().Append(new YearMonthInterval(14)).AppendNull().Build()),
        new("interval(dt)", F(IntervalType.DayTime), () => new DayTimeIntervalArray.Builder().Append(new DayTimeInterval(1, 500)).AppendNull().Build()),
        new("interval(mdn)", F(IntervalType.MonthDayNanosecond), () => new MonthDayNanosecondIntervalArray.Builder().Append(new MonthDayNanosecondInterval(1, 2, 3)).AppendNull().Build()),
        new("list<int32>", F(new ListType(Int32Type.Default)), Int32List),
        new("list<decimal(10,2)>", F(new ListType(new Decimal128Type(10, 2))), DecimalList),
        new("list<string>", F(new ListType(StringType.Default)), StringList),
        new("list<binary>", F(new ListType(BinaryType.Default)), BinaryList),
        new("list<timestamp>", F(new ListType(new TimestampType(TimeUnit.Microsecond, (string?)null))), TimestampList),
        new("list<uuid>", F(new ListType(Logical(ArrowTypeMap.GetLogicalType(typeof(Guid))))), UuidList),
        new("list<struct>", F(new ListType(StructOfInt.Fields[0])), StructList),
        new("largelist", F(new LargeListType(Int32Type.Default)), () => BuildLargeList()),
        new("fixedlist", F(new FixedSizeListType(Int32Type.Default, 2)), () => BuildFixedList()),
        new("listview", F(new ListViewType(Int32Type.Default)), () => BuildListView()),
        new("largelistview", F(new LargeListViewType(Int32Type.Default)), () => BuildLargeListView()),
        new("struct", F(StructType), BuildStruct),
        new("map", F(MapOfString), BuildMap),
        new("union(sparse)", F(Union(UnionMode.Sparse)), BuildSparseUnion),
        new("union(dense)", F(Union(UnionMode.Dense)), BuildDenseUnion),
        new("dictionary", F(new DictionaryType(Int32Type.Default, StringType.Default, false)), BuildDictionary),
        new("runend", F(new RunEndEncodedType(Int32Type.Default, Int32Type.Default)), BuildRunEnd),
    ];

    public static ArrowTypeCase Named(string name) => All.Single(c => c.Name == name);

    private static readonly Guid OtherUuid = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");
    private static readonly TimestampType Naive = new(TimeUnit.Microsecond, (string?)null);

    /// <summary>
    /// Nested, sliced and dictionary-encoded columns read against a value written out by hand, not
    /// against another reading: the cells a column of the catalogue holds as a value then a null never
    /// exercise a slice that starts on a valid row.
    /// </summary>
    public static readonly ArrowTypeReading[] Readings =
    [
        new("fixedlist", F(new FixedSizeListType(Int32Type.Default, 2)), () => BuildFixedList(), 0,
            ["[Int32:1,Int32:2]", "null"]),
        new("fixedlist sliced onto a valid row", F(new FixedSizeListType(Int32Type.Default, 2)), BuildThreeFixedLists, 1,
            ["[Int32:3,Int32:4]", "[Int32:5,Int32:6]"]),
        new("list sliced onto a valid row", F(new ListType(Int32Type.Default)), BuildThreeLists, 1,
            ["[Int32:2,Int32:3]", "[Int32:4]"]),
        new("struct sliced onto a valid row", F(StructType), BuildThreeStructs, 1,
            ["{a=Int32:2,b=String:y}", "{a=Int32:3,b=String:z}"]),
        new("map sliced onto a valid row", F(MapOfString), BuildThreeMaps, 1,
            ["{b=Int32:2,c=Int32:3}", "{d=Int32:4}"]),
        new("dictionary of uuid", F(new DictionaryType(Int32Type.Default, new FixedSizeBinaryType(16), false), ("ARROW:extension:name", "arrow.uuid")),
            BuildUuidDictionary, 0, [$"Guid:{OtherUuid}", $"Guid:{Uuid}", "null"]),
        new("dictionary of uuid sliced onto a valid row", F(new DictionaryType(Int32Type.Default, new FixedSizeBinaryType(16), false), ("ARROW:extension:name", "arrow.uuid")),
            BuildUuidDictionary, 1, [$"Guid:{Uuid}", "null"]),
        new("dictionary of naive timestamp", F(new DictionaryType(Int32Type.Default, Naive, false)),
            BuildTimestampDictionary, 0, ["DateTime:2024-01-02T03:04:05.1234560", "null"]),
        new("dictionary of naive timestamp, read without its field", null,
            BuildTimestampDictionary, 0, ["DateTime:2024-01-02T03:04:05.1234560", "null"]),
        new("dictionary of zoned timestamp", F(new DictionaryType(Int32Type.Default, new TimestampType(TimeUnit.Microsecond, "UTC"), false)),
            BuildZonedTimestampDictionary, 0, ["DateTimeOffset:2024-01-02T03:04:05.1234560+00:00", "null"]),
        new("naive timestamp, read without its field", null,
            () => Timestamp(Naive), 0, ["DateTime:2024-01-02T03:04:05.1234560", "null"]),
        new("decimal.MaxValue in decimal(38,0)", F(new Decimal128Type(38, 0)),
            () => DecimalCells(new Decimal128Type(38, 0), "79228162514264337593543950335", "-79228162514264337593543950335", null), 0,
            ["Decimal:79228162514264337593543950335", "Decimal:-79228162514264337593543950335", "null"]),
        new("28 decimals in decimal(38,30)", F(new Decimal128Type(38, 30)),
            () => DecimalCells(new Decimal128Type(38, 30), "0.1234567890123456789012345678", "-0.5", null), 0,
            ["Decimal:0.1234567890123456789012345678", "Decimal:-0.5000000000000000000000000000", "null"]),
        new("20 integer digits past 2^96 unscaled in an undeclared decimal", Logical(ArrowTypeMap.DefaultDecimal),
            () => DecimalCells(ArrowTypeMap.DefaultDecimalType, "99999999999999999999.5", "-10000000000000000000.5", null), 0,
            ["Decimal:99999999999999999999.5", "Decimal:-10000000000000000000.5", "null"]),
        new("half in decimal256(60,40)", F(new Decimal256Type(60, 40)),
            () => DecimalCells(new Decimal256Type(60, 40), "0.5", null), 0,
            ["Decimal:0.5", "null"]),
        new("time32(s) from midnight to a second before the next", F(new Time32Type(TimeUnit.Second)),
            () => TimeCells(new Time32Type(TimeUnit.Second), 0, 86_399, null), 0,
            ["TimeOnly:00:00:00.0000000", "TimeOnly:23:59:59.0000000", "null"]),
        new("time32(ms) from midnight to a millisecond before the next", F(new Time32Type(TimeUnit.Millisecond)),
            () => TimeCells(new Time32Type(TimeUnit.Millisecond), 0, 86_399_999, null), 0,
            ["TimeOnly:00:00:00.0000000", "TimeOnly:23:59:59.9990000", "null"]),
        new("time64(us) from midnight to a microsecond before the next", F(new Time64Type(TimeUnit.Microsecond)),
            () => TimeCells(new Time64Type(TimeUnit.Microsecond), 0, 86_399_999_999L, null), 0,
            ["TimeOnly:00:00:00.0000000", "TimeOnly:23:59:59.9999990", "null"]),
        new("time64(ns) from midnight to a nanosecond before the next", F(new Time64Type(TimeUnit.Nanosecond)),
            () => TimeCells(new Time64Type(TimeUnit.Nanosecond), 0, 86_399_999_999_999L, null), 0,
            ["TimeOnly:00:00:00.0000000", "TimeOnly:23:59:59.9999999", "null"]),
    ];

    /// <summary>
    /// A time of day column whose second cell lies outside a day, from 0 included to 24 hours excluded in
    /// the field's own unit, between a cell it reads and a null: each reading refuses that cell naming the
    /// column, at its own index whole and at the first once sliced. Written as stored counts, since a
    /// builder takes a <see cref="TimeOnly"/>, which is always inside a day.
    /// </summary>
    public static readonly ArrowTypeCase[] OutsideADay =
    [
        OutsideOfADay("time32(s) at -1", new Time32Type(TimeUnit.Second), 3_600, -1),
        OutsideOfADay("time32(s) at a day", new Time32Type(TimeUnit.Second), 3_600, 86_400),
        OutsideOfADay("time32(s) at int.MinValue", new Time32Type(TimeUnit.Second), 3_600, int.MinValue),
        OutsideOfADay("time32(ms) at -1", new Time32Type(TimeUnit.Millisecond), 3_600_000, -1),
        OutsideOfADay("time32(ms) at a day", new Time32Type(TimeUnit.Millisecond), 3_600_000, 86_400_000),
        OutsideOfADay("time64(us) at -1", new Time64Type(TimeUnit.Microsecond), 3_600_000_000L, -1),
        OutsideOfADay("time64(us) at a day", new Time64Type(TimeUnit.Microsecond), 3_600_000_000L, 86_400_000_000L),
        OutsideOfADay("time64(ns) at -1", new Time64Type(TimeUnit.Nanosecond), 3_600_000_000_000L, -1),
        OutsideOfADay("time64(ns) at -99", new Time64Type(TimeUnit.Nanosecond), 3_600_000_000_000L, -99),
        OutsideOfADay("time64(ns) at -100", new Time64Type(TimeUnit.Nanosecond), 3_600_000_000_000L, -100),
        OutsideOfADay("time64(ns) at a day", new Time64Type(TimeUnit.Nanosecond), 3_600_000_000_000L, 86_400_000_000_000L),
        OutsideOfADay("time64(ns) at long.MaxValue", new Time64Type(TimeUnit.Nanosecond), 3_600_000_000_000L, long.MaxValue),
    ];

    private static ArrowTypeCase OutsideOfADay(string name, IArrowType type, long inside, long outside)
        => new(name, F(type), () => TimeCells(type, inside, outside, null));

    /// <summary>
    /// A decimal column whose second cell no <see cref="decimal"/> reads without loss, or that is past its
    /// precision, between a cell it reads and a null: each reading refuses that cell naming the column, at
    /// its own index whole and at the first once sliced. Written byte for byte, since a builder spells
    /// none of them, or admits one past the precision.
    /// </summary>
    public static readonly ArrowTypeCase[] Unheld =
    [
        new("30 digits in decimal(38,18)", F(new Decimal128Type(38, 18)),
            () => DecimalCells(new Decimal128Type(38, 18), "1.5", "123456789012.123456789012345678", null)),
        new("30 digits in an undeclared decimal", Logical(ArrowTypeMap.DefaultDecimal),
            () => DecimalCells(ArrowTypeMap.DefaultDecimalType, "1.5", "-123456789012.123456789012345678", null)),
        new("1e-30 in decimal(38,30)", F(new Decimal128Type(38, 30)),
            () => DecimalCells(new Decimal128Type(38, 30), "0.5", "0.000000000000000000000000000001", null)),
        new("1e20 in decimal(38,18)", F(new Decimal128Type(38, 18)),
            () => DecimalCells(new Decimal128Type(38, 18), "99999999999999999999.5", "100000000000000000000", null)),
        new("1e20 in an undeclared decimal", Logical(ArrowTypeMap.DefaultDecimal),
            () => DecimalCells(ArrowTypeMap.DefaultDecimalType, "1.5", "-100000000000000000000", null)),
        new("1e26 in decimal(30,5)", F(new Decimal128Type(30, 5)),
            () => DecimalCells(new Decimal128Type(30, 5), "1.5", "100000000000000000000000000", null)),
        new("2^96 in decimal(38,0)", F(new Decimal128Type(38, 0)),
            () => DecimalCells(new Decimal128Type(38, 0), "79228162514264337593543950335", "-79228162514264337593543950336", null)),
        new("38 digits in decimal(38,0)", F(new Decimal128Type(38, 0)),
            () => DecimalCells(new Decimal128Type(38, 0), "1", "12345678901234567890123456789012345678", null)),
        new("1e-30 in decimal256(60,40)", F(new Decimal256Type(60, 40)),
            () => DecimalCells(new Decimal256Type(60, 40), "0.5", "0.000000000000000000000000000001", null)),
        new("1e45 in decimal256(50,4)", F(new Decimal256Type(50, 4)),
            () => DecimalCells(new Decimal256Type(50, 4), "4.29", "1000000000000000000000000000000000000000000000", null)),
    ];

    /// <summary>A struct whose fields differ only by case, and a row of it: it has no single reading.</summary>
    public static readonly StructType CaseCollision = new([new Field("a", Int32Type.Default, true), new Field("A", Int32Type.Default, true)]);

    public static IArrowArray BuildCaseCollision()
        => new StructArray(CaseCollision, 2,
            [new Int32Array.Builder().Append(1).AppendNull().Build(), new Int32Array.Builder().Append(2).AppendNull().Build()],
            new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build(), 1);

    private static IArrowArray BuildThreeFixedLists()
        => new FixedSizeListArray(new FixedSizeListType(Int32Type.Default, 2), 3,
            new Int32Array.Builder().AppendRange([1, 2, 3, 4, 5, 6]).Build(), ArrowBuffer.Empty, 0, 0);

    private static IArrowArray BuildThreeLists()
    {
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(3).Append(4).Build();
        return new ListArray(new ListType(Int32Type.Default), 3, offsets,
            new Int32Array.Builder().AppendRange([1, 2, 3, 4]).Build(), ArrowBuffer.Empty, 0, 0);
    }

    private static IArrowArray BuildThreeMaps()
    {
        var entries = new StructArray(
            new StructType([MapOfString.KeyField, MapOfString.ValueField]), 4,
            [new StringArray.Builder().Append("a").Append("b").Append("c").Append("d").Build(), new Int32Array.Builder().AppendRange([1, 2, 3, 4]).Build()],
            ArrowBuffer.Empty);
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(3).Append(4).Build();
        return new MapArray(MapOfString, 3, offsets, entries, ArrowBuffer.Empty, 0, 0);
    }

    private static IArrowArray BuildThreeStructs()
        => new StructArray(StructType, 3,
            [new Int32Array.Builder().AppendRange([1, 2, 3]).Build(), new StringArray.Builder().Append("x").Append("y").Append("z").Build()],
            ArrowBuffer.Empty, 0);

    private static IArrowArray BuildUuidDictionary()
    {
        var uuids = new Apache.Arrow.Serialization.Reflection.FixedSizeBinaryArrayBuilder(16);
        uuids.Append(ArrowTypeMap.ToArrowUuidBytes(Uuid));
        uuids.Append(ArrowTypeMap.ToArrowUuidBytes(OtherUuid));
        return new DictionaryArray(new DictionaryType(Int32Type.Default, new FixedSizeBinaryType(16), false),
            new Int32Array.Builder().Append(1).Append(0).AppendNull().Build(), uuids.Build());
    }

    private static IArrowArray BuildTimestampDictionary()
        => new DictionaryArray(new DictionaryType(Int32Type.Default, Naive, false),
            new Int32Array.Builder().Append(0).AppendNull().Build(),
            new TimestampArray.Builder(Naive).Append(Instant).Build());

    private static IArrowArray BuildZonedTimestampDictionary()
    {
        var zoned = new TimestampType(TimeUnit.Microsecond, "UTC");
        return new DictionaryArray(new DictionaryType(Int32Type.Default, zoned, false),
            new Int32Array.Builder().Append(0).AppendNull().Build(),
            new TimestampArray.Builder(zoned).Append(Instant).Build());
    }

    private static IArrowArray Fixed(int width, byte[] value)
    {
        var builder = new Apache.Arrow.Serialization.Reflection.FixedSizeBinaryArrayBuilder(width);
        builder.Append(value);
        builder.AppendNull();
        return builder.Build();
    }

    private static IArrowArray Timestamp(TimestampType type)
    {
        var whole = type.Unit == TimeUnit.Second ? new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero) : Instant;
        return new TimestampArray.Builder(type).Append(whole).AppendNull().Build();
    }

    private static IArrowArray Int32List()
    {
        var builder = new ListArray.Builder(Int32Type.Default);
        var values = (Int32Array.Builder)builder.ValueBuilder;
        builder.Append();
        values.Append(1);
        values.Append(2);
        builder.AppendNull();
        return builder.Build();
    }

    /// <summary>
    /// A Decimal128 or Decimal256 column of the given values at its scale, null for a null, written into
    /// its buffer as the unscaled two's complement integer.
    /// </summary>
    /// <summary>A time of day column from the counts it stores in its unit, null for a null cell: a count no builder writes.</summary>
    private static IArrowArray TimeCells(IArrowType type, params long?[] stored)
    {
        var width = type is Time32Type ? 4 : 8;
        var buffer = new byte[width * stored.Length];
        var validity = new ArrowBuffer.BitmapBuilder();
        var nulls = 0;
        for (var i = 0; i < stored.Length; i++)
        {
            BitConverter.GetBytes(stored[i] ?? 0).AsSpan(0, width).CopyTo(buffer.AsSpan(i * width));
            validity.Append(stored[i].HasValue);
            if (!stored[i].HasValue) nulls++;
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(type, stored.Length, nulls, 0, [validity.Build(), new ArrowBuffer(buffer)]));
    }

    private static IArrowArray DecimalCells(FixedSizeBinaryType type, params string?[] values)
    {
        var scale = type switch { Decimal128Type d => d.Scale, Decimal256Type d => d.Scale, _ => throw new ArgumentException(type.Name) };
        var width = type.ByteWidth;
        var buffer = new byte[values.Length * width];
        var validity = new ArrowBuffer.BitmapBuilder();
        var nulls = 0;
        for (var i = 0; i < values.Length; i++)
        {
            validity.Append(values[i] is not null);
            if (values[i] is not { } text) { nulls++; continue; }
            var point = text.IndexOf('.');
            var fraction = point < 0 ? "" : text[(point + 1)..];
            var unscaled = BigInteger.Parse((point < 0 ? text : text[..point]) + fraction.PadRight(scale, '0'), CultureInfo.InvariantCulture);
            var cell = buffer.AsSpan(i * width, width);
            cell.Fill(unscaled.Sign < 0 ? (byte)0xFF : (byte)0);
            unscaled.ToByteArray().CopyTo(cell);
        }
        var data = new ArrayData(type, values.Length, nulls, 0, [validity.Build(), new ArrowBuffer(buffer)]);
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray DecimalList()
    {
        var builder = new ListArray.Builder(new Decimal128Type(10, 2));
        var values = (Decimal128Array.Builder)builder.ValueBuilder;
        builder.Append();
        values.Append(4.29m);
        builder.AppendNull();
        return builder.Build();
    }

    private static IArrowArray StringList()
    {
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(2).Append(2).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new ListArray(new ListType(StringType.Default), 2, offsets, new StringArray.Builder().Append("héllo").Append("b").Build(), valid, 1, 0);
    }

    private static IArrowArray BinaryList()
    {
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(2).Append(2).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new ListArray(new ListType(BinaryType.Default), 2, offsets, new BinaryArray.Builder().Append("abc"u8).Append("def"u8).Build(), valid, 1, 0);
    }

    private static IArrowArray TimestampList()
    {
        var type = new TimestampType(TimeUnit.Microsecond, (string?)null);
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(1).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new ListArray(new ListType(type), 2, offsets, new TimestampArray.Builder(type).Append(Instant).Build(), valid, 1, 0);
    }

    private static IArrowArray UuidList()
    {
        var elements = new Apache.Arrow.Serialization.Reflection.FixedSizeBinaryArrayBuilder(16);
        elements.Append(ArrowTypeMap.ToArrowUuidBytes(Uuid));
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(1).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new ListArray(new ListType(Logical(ArrowTypeMap.GetLogicalType(typeof(Guid)))), 2, offsets, elements.Build(), valid, 1, 0);
    }

    private static IArrowArray StructList()
    {
        var element = new StructType([new Field("a", Int32Type.Default, true)]);
        var children = new StructArray(element, 1, [new Int32Array.Builder().Append(1).Build()], ArrowBuffer.Empty);
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(1).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new ListArray(new ListType(new Field("item", element, true)), 2, offsets, children, valid, 1, 0);
    }

    private static IArrowArray BuildLargeList()
    {
        var offsets = new ArrowBuffer.Builder<long>().Append(0).Append(2).Append(2).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new LargeListArray(new LargeListType(Int32Type.Default), 2, offsets, new Int32Array.Builder().Append(1).Append(2).Build(), valid, 1, 0);
    }

    private static IArrowArray BuildFixedList()
    {
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new FixedSizeListArray(new FixedSizeListType(Int32Type.Default, 2), 2,
            new Int32Array.Builder().Append(1).Append(2).Append(0).Append(0).Build(), valid, 1, 0);
    }

    private static IArrowArray BuildListView()
    {
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(2).Build();
        var sizes = new ArrowBuffer.Builder<int>().Append(2).Append(0).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new ListViewArray(new ListViewType(Int32Type.Default), 2, offsets, sizes, new Int32Array.Builder().Append(1).Append(2).Build(), valid, 1, 0);
    }

    private static IArrowArray BuildLargeListView()
    {
        var offsets = new ArrowBuffer.Builder<long>().Append(0).Append(2).Build();
        var sizes = new ArrowBuffer.Builder<long>().Append(2).Append(0).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new LargeListViewArray(new LargeListViewType(Int32Type.Default), 2, offsets, sizes, new Int32Array.Builder().Append(1).Append(2).Build(), valid, 1, 0);
    }

    private static IArrowArray BuildStruct()
    {
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new StructArray(StructType, 2,
            [new Int32Array.Builder().Append(1).AppendNull().Build(), new StringArray.Builder().Append("x").AppendNull().Build()],
            valid, 1);
    }

    private static IArrowArray BuildMap()
    {
        var entries = new StructArray(
            new StructType([MapOfString.KeyField, MapOfString.ValueField]), 1,
            [new StringArray.Builder().Append("a").Build(), new Int32Array.Builder().Append(1).Build()],
            ArrowBuffer.Empty);
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(1).Append(1).Build();
        var valid = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        return new MapArray(MapOfString, 2, offsets, entries, valid, 1, 0);
    }

    private static UnionType Union(UnionMode mode)
        => new([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)], [0, 1], mode);

    private static IArrowArray BuildSparseUnion()
    {
        var ids = new ArrowBuffer.Builder<byte>().Append(0).Append(1).Build();
        return new SparseUnionArray(Union(UnionMode.Sparse), 2,
            [new Int32Array.Builder().Append(1).AppendNull().Build(), new StringArray.Builder().AppendNull().Append("x").Build()],
            ids, 0, 0);
    }

    private static IArrowArray BuildDenseUnion()
    {
        var ids = new ArrowBuffer.Builder<byte>().Append(0).Append(1).Build();
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(0).Build();
        return new DenseUnionArray(Union(UnionMode.Dense), 2,
            [new Int32Array.Builder().Append(1).Build(), new StringArray.Builder().Append("x").Build()],
            ids, offsets, 0, 0);
    }

    private static IArrowArray BuildDictionary()
        => new DictionaryArray(new DictionaryType(Int32Type.Default, StringType.Default, false),
            new Int32Array.Builder().Append(0).AppendNull().Build(),
            new StringArray.Builder().Append("a").Build());

    private static IArrowArray BuildRunEnd()
        => new RunEndEncodedArray(new Int32Array.Builder().Append(1).Append(2).Build(), new Int32Array.Builder().Append(7).AppendNull().Build());
}
