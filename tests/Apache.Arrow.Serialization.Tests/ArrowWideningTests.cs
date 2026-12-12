using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Serialization.Tests;

/// <summary>
/// <see cref="ArrowWidening"/> is the appender's rule read once per pair of types: a type widens to another
/// exactly when the appender writes the first one's extreme values into the second and reads them back unchanged.
/// </summary>
public class ArrowWideningTests
{
    private static readonly (IArrowType Type, object[] Extremes)[] Sources =
    [
        (Int8Type.Default, [sbyte.MinValue, sbyte.MaxValue]),
        (Int16Type.Default, [short.MinValue, short.MaxValue]),
        (Int32Type.Default, [int.MinValue, int.MaxValue]),
        (Int64Type.Default, [long.MinValue, long.MaxValue]),
        (UInt8Type.Default, [byte.MinValue, byte.MaxValue]),
        (UInt16Type.Default, [ushort.MinValue, ushort.MaxValue]),
        (UInt32Type.Default, [uint.MinValue, uint.MaxValue]),
        (UInt64Type.Default, [ulong.MinValue, ulong.MaxValue]),
        (FloatType.Default, [float.MinValue, float.MaxValue, 0.1f]),
        (DoubleType.Default, [double.MinValue, double.MaxValue, 0.1]),
    ];

    private static readonly IArrowType[] Targets =
    [
        Int8Type.Default, Int16Type.Default, Int32Type.Default, Int64Type.Default,
        UInt8Type.Default, UInt16Type.Default, UInt32Type.Default, UInt64Type.Default,
        FloatType.Default, DoubleType.Default,
        new Decimal128Type(2, 0), new Decimal128Type(3, 0), new Decimal128Type(5, 0), new Decimal128Type(10, 2),
        new Decimal128Type(10, 0), new Decimal128Type(19, 0), new Decimal128Type(20, 0), new Decimal128Type(28, 4),
    ];

    public static TheoryData<string, string> Pairs()
    {
        var pairs = new TheoryData<string, string>();
        foreach (var (source, _) in Sources)
            foreach (var target in Targets)
                pairs.Add(ArrowTypeMap.Spell(source), ArrowTypeMap.Spell(target));
        return pairs;
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void A_Type_Widens_Exactly_When_The_Appender_Keeps_Its_Extremes(string source, string target)
    {
        var (sourceType, extremes) = Sources.Single(s => ArrowTypeMap.Spell(s.Type) == source);
        var targetType = Targets.Single(t => ArrowTypeMap.Spell(t) == target);
        var field = new Field("v", targetType, true);

        Assert.Equal(extremes.All(value => Keeps(field, value)), ArrowWidening.Widens(sourceType, targetType));
    }

    [Theory]
    [InlineData(typeof(sbyte), typeof(int), true)]
    [InlineData(typeof(uint), typeof(long), true)]
    [InlineData(typeof(int), typeof(long), true)]
    [InlineData(typeof(long), typeof(decimal), true)]
    [InlineData(typeof(float), typeof(double), true)]
    [InlineData(typeof(int), typeof(double), true)]
    [InlineData(typeof(long), typeof(float), false)]
    [InlineData(typeof(long), typeof(double), false)]
    [InlineData(typeof(double), typeof(float), false)]
    [InlineData(typeof(double), typeof(decimal), false)]
    [InlineData(typeof(int), typeof(uint), false)]
    [InlineData(typeof(ulong), typeof(long), false)]
    [InlineData(typeof(decimal), typeof(long), false)]
    [InlineData(typeof(string), typeof(long), false)]
    public void The_Clr_Rule_Reads_The_Same_Table(Type source, Type target, bool expected)
        => Assert.Equal(expected, ArrowWidening.Widens(source, target));

    [Theory]
    [InlineData(10, 2, false)]
    [InlineData(21, 2, true)]
    [InlineData(19, 0, true)]
    [InlineData(18, 0, false)]
    public void An_Integer_Widens_To_A_Decimal_Only_Where_The_Precision_Holds_Its_Values(int precision, int scale, bool expected)
        => Assert.Equal(expected, ArrowWidening.Widens(Int64Type.Default, new Decimal128Type(precision, scale)));

    // A decimal reads at its own scale, and a timestamp as a wall clock without a zone and as an instant with one, so
    // each extreme is the value a column of the type gives back: its widest values both ways and its smallest step.
    private static readonly (string Name, IArrowType Type, object[] Extremes)[] ValueSources =
    [
        ("decimal128(5, 2)", new Decimal128Type(5, 2), [-999.99m, 999.99m, 0.01m]),
        ("decimal128(10, 2)", new Decimal128Type(10, 2), [-99999999.99m, 99999999.99m, 0.01m]),
        ("decimal128(10, 3)", new Decimal128Type(10, 3), [-9999999.999m, 9999999.999m, 0.001m]),
        ("decimal128(12, 2)", new Decimal128Type(12, 2), [-9999999999.99m, 9999999999.99m, 0.01m]),
        ("decimal256(18, 2)", new Decimal256Type(18, 2), [-9999999999999999.99m, 9999999999999999.99m, 0.01m]),
        ("decimal32(9, 2)", new Decimal32Type(9, 2), [-9999999.99m, 9999999.99m, 0.01m]),
        ("decimal64(18, 3)", new Decimal64Type(18, 3), [-999999999999999.999m, 999999999999999.999m, 0.001m]),
        ("timestamp[s]", Timestamp(TimeUnit.Second, null), WallClocks(TimeSpan.TicksPerSecond)),
        ("timestamp[ms]", Timestamp(TimeUnit.Millisecond, null), WallClocks(TimeSpan.TicksPerMillisecond)),
        ("timestamp[us]", Timestamp(TimeUnit.Microsecond, null), WallClocks(TimeSpan.TicksPerMicrosecond)),
        ("timestamp[us, UTC]", Timestamp(TimeUnit.Microsecond, "UTC"), Instants(WallClocks(TimeSpan.TicksPerMicrosecond))),
        ("timestamp[us, Asia/Tokyo]", Timestamp(TimeUnit.Microsecond, "Asia/Tokyo"), Instants(WallClocks(TimeSpan.TicksPerMicrosecond))),
        ("timestamp[ns]", Timestamp(TimeUnit.Nanosecond, null), NanosecondWallClocks()),
        ("timestamp[ns, UTC]", Timestamp(TimeUnit.Nanosecond, "UTC"), Instants(NanosecondWallClocks())),
    ];

    private static readonly (string Name, IArrowType Type)[] ValueTargets =
    [
        ("decimal128(5, 2)", new Decimal128Type(5, 2)), ("decimal128(10, 2)", new Decimal128Type(10, 2)),
        ("decimal128(10, 3)", new Decimal128Type(10, 3)), ("decimal128(12, 2)", new Decimal128Type(12, 2)),
        ("decimal128(12, 4)", new Decimal128Type(12, 4)), ("decimal128(18, 2)", new Decimal128Type(18, 2)),
        ("decimal256(20, 3)", new Decimal256Type(20, 3)), ("decimal256(18, 2)", new Decimal256Type(18, 2)),
        ("int64", Int64Type.Default), ("double", DoubleType.Default),
        ("timestamp[s]", Timestamp(TimeUnit.Second, null)), ("timestamp[ms]", Timestamp(TimeUnit.Millisecond, null)),
        ("timestamp[us]", Timestamp(TimeUnit.Microsecond, null)), ("timestamp[ns]", Timestamp(TimeUnit.Nanosecond, null)),
        ("timestamp[s, UTC]", Timestamp(TimeUnit.Second, "UTC")), ("timestamp[us, UTC]", Timestamp(TimeUnit.Microsecond, "UTC")),
        ("timestamp[ns, UTC]", Timestamp(TimeUnit.Nanosecond, "UTC")),
    ];

    public static TheoryData<string, string> ValuePairs()
    {
        var pairs = new TheoryData<string, string>();
        foreach (var (source, _, _) in ValueSources)
            foreach (var (target, _) in ValueTargets)
                pairs.Add(source, target);
        return pairs;
    }

    [Theory]
    [MemberData(nameof(ValuePairs))]
    public void A_Decimal_Or_A_Timestamp_Widens_Exactly_When_The_Appender_Keeps_Its_Extremes(string source, string target)
    {
        var (_, sourceType, extremes) = ValueSources.Single(s => s.Name == source);
        var targetType = ValueTargets.Single(t => t.Name == target).Type;
        var field = new Field("v", targetType, true);

        Assert.Equal(extremes.All(value => KeepsValue(field, value)), ArrowWidening.Widens(sourceType, targetType));
    }

    private static TimestampType Timestamp(TimeUnit unit, string? zone) => new(unit, zone);

    // The first and the last wall clock a DateTime holds, counted in a unit of the given ticks, and one step past midnight.
    private static object[] WallClocks(long ticksPerUnit) =>
    [
        DateTime.MinValue,
        new DateTime(DateTime.MaxValue.Ticks - DateTime.MaxValue.Ticks % ticksPerUnit, DateTimeKind.Unspecified),
        new DateTime(2024, 1, 2, 0, 0, 0, DateTimeKind.Unspecified).AddTicks(ticksPerUnit),
    ];

    // Nanoseconds reach from about 1677 to 2262; a DateTime reads them at 100 ns.
    private static object[] NanosecondWallClocks() =>
    [
        DateTime.SpecifyKind(DateTime.UnixEpoch.AddTicks(long.MinValue / 100 + 1), DateTimeKind.Unspecified),
        DateTime.SpecifyKind(DateTime.UnixEpoch.AddTicks(long.MaxValue / 100), DateTimeKind.Unspecified),
        new DateTime(2024, 1, 2, 0, 0, 0, DateTimeKind.Unspecified).AddTicks(1),
    ];

    private static object[] Instants(object[] wallClocks)
        => wallClocks.Select(v => (object)TemporalNormalization.ToOffset((DateTime)v)).ToArray();

    // Written, then read back as the value it now is: a timestamp compares as the instant its count names.
    private static bool KeepsValue(Field field, object value)
    {
        var appender = ArrowTypeMap.CompileAppender(field);
        try
        {
            appender.Append(value);
        }
        catch (ArrowValueException)
        {
            return false;
        }

        var column = appender.Build();
        try
        {
            var read = ArrowTypeMap.GetValue(column, 0, field)!;
            return (value, read) switch
            {
                (DateTime or DateTimeOffset, DateTime or DateTimeOffset) => Instant(value) == Instant(read),
                (DateTime or DateTimeOffset, _) or (_, DateTime or DateTimeOffset) => false,
                _ => Same(value, read)
            };
        }
        finally
        {
            (column as IDisposable)?.Dispose();
        }
    }

    private static long Instant(object value)
        => (value is DateTime wallClock ? TemporalNormalization.ToOffset(wallClock) : (DateTimeOffset)value).UtcTicks;

    private static bool Keeps(Field field, object value)
    {
        var appender = ArrowTypeMap.CompileAppender(field);
        try
        {
            appender.Append(value);
        }
        catch (ArrowValueException)
        {
            return false;
        }

        var column = appender.Build();
        try
        {
            return Same(value, ArrowTypeMap.GetValue(column, 0, field)!);
        }
        finally
        {
            (column as IDisposable)?.Dispose();
        }
    }

    private static bool Same(object written, object read)
        => written is float or double || read is float or double
            ? Convert.ToDouble(written) == Convert.ToDouble(read)
            : Convert.ToDecimal(written) == Convert.ToDecimal(read);
}
