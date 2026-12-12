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
