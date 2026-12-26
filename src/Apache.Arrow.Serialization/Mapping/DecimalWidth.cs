using System;
using System.Buffers.Binary;
using System.Numerics;
using Apache.Arrow.Types;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>
/// The width of a decimal column and how a value of it reads, whichever road it takes: at the scale the
/// column declares, or bare when it declares none. Arrow stores one scale per column, so a column that
/// declares none cannot give back the scale each value was written at, and a read path that kept it
/// would disagree with the one that went through Arrow.
/// </summary>
public sealed class DecimalWidth
{
    // Dividing by one at the largest scale leaves the smallest scale that keeps the value exact.
    private const decimal One = 1.0000000000000000000000000000m;
    internal const int MaxDigitsOfADecimal = 28;

    // One at each scale: multiplying by it pads, and never rounds, since the value does not change.
    private static readonly decimal[] Ones = BuildOnes();

    // The unscaled integer of a decimal stays below it.
    private static readonly Int128 DecimalBits = Int128.One << 96;

    /// <summary>The width of a column that declares none, which <see cref="ArrowTypeMap.DefaultDecimal"/> marks.</summary>
    public static DecimalWidth Undeclared { get; } = new(ArrowTypeMap.DefaultDecimalType.Precision, ArrowTypeMap.DefaultDecimalType.Scale, declared: false);

    private readonly decimal? _integerLimit;

    private DecimalWidth(int precision, int scale, bool declared)
    {
        Precision = precision;
        Scale = scale;
        Declared = declared;
        _integerLimit = IntegerLimit(precision, scale);
    }

    public int Precision { get; }
    public int Scale { get; }

    /// <summary>Whether the source said this width, rather than the default standing in.</summary>
    public bool Declared { get; }

    /// <summary>
    /// The width of what a source declares. Anything a Decimal128 cannot express (no precision, one past 38,
    /// a scale outside it) is no declaration: <see cref="Undeclared"/> stands in, and bounds what the column
    /// carries.
    /// </summary>
    public static DecimalWidth Of(int? precision, int? scale)
        => precision is int p && p >= 1 && p <= ArrowTypeMap.DefaultDecimalType.Precision && scale is int s && s >= 0 && s <= p
            ? new DecimalWidth(p, s, declared: true)
            : Undeclared;

    /// <summary>The width a Decimal128 field carries; its undeclared mark says the width is the default.</summary>
    public static DecimalWidth Of(Field field)
        => field.DataType is Decimal128Type d && !ArrowTypeMap.IsUndeclaredDecimal(field)
            ? Of(d.Precision, d.Scale)
            : Undeclared;

    /// <summary>
    /// The width a column holds a written value to: a Decimal128 as <see cref="Of(Field)"/> reads it, a decimal
    /// of another storage at the precision and scale it declares. A Decimal256 builder counts no digits, so
    /// without this a value past its precision would be written whole.
    /// </summary>
    public static DecimalWidth OfColumn(Field field)
        => field.DataType is not Decimal128Type && ArrowTypeMap.DecimalShape(field.DataType) is var (precision, scale)
                && !ArrowTypeMap.IsUndeclaredDecimal(field)
            ? new DecimalWidth(precision, scale, declared: true)
            : Of(field);

    /// <summary>
    /// How a reader reads <paramref name="value"/>: false when a column of this width has no form for it,
    /// more decimals than its scale or more integer digits than its precision leaves, so that every road
    /// refuses it alike, the one avoiding Arrow included. Trailing zeros alone are never a reason.
    /// </summary>
    public bool TryRead(decimal value, out decimal read)
    {
        var bare = Bare(value);
        if (bare.Scale > Scale || (_integerLimit is { } limit && Math.Abs(bare) >= limit))
        {
            read = default;
            return false;
        }

        read = Declared ? AtScale(bare, Scale) : bare;
        return true;
    }

    /// <summary>The value with no trailing zeros.</summary>
    public static decimal Bare(decimal value) => value.Scale == 0 ? value : value / One;

    /// <summary>Whether a column of <paramref name="scale"/> decimals keeps every digit of the value.</summary>
    public static bool Keeps(decimal value, int scale) => value.Scale <= scale || Bare(value).Scale <= scale;

    /// <summary>
    /// The value a builder of <paramref name="scale"/> decimals takes: it refuses more decimals than its
    /// own, trailing zeros included, so those go first.
    /// </summary>
    public static decimal ForBuilder(decimal value, int scale) => value.Scale > scale ? Bare(value) : value;

    // At most the digits a decimal holds, which is also how far an Arrow reading of the column goes. A
    // product that is zero keeps no scale, where an Arrow reading of zero does.
    private static decimal AtScale(decimal value, int scale)
    {
        var missing = scale - value.Scale;
        if (missing <= 0) return value;
        return value == 0m
            ? new decimal(0, 0, 0, false, (byte)Math.Min(scale, MaxDigitsOfADecimal))
            : value * Ones[Math.Min(missing, MaxDigitsOfADecimal)];
    }

    private static decimal[] BuildOnes()
    {
        var ones = new decimal[MaxDigitsOfADecimal + 1];
        ones[0] = 1m;
        for (var i = 1; i < ones.Length; i++) ones[i] = ones[i - 1] * 1.0m;
        return ones;
    }

    // The integer digits the precision leaves, at any precision. A builder is no bound: a Decimal128 one
    // counts the digits of the decimal it is handed, before padding it to the column's scale, and a
    // Decimal256 one counts none. Null when no decimal reaches the limit.
    private static decimal? IntegerLimit(int precision, int scale)
    {
        if (precision - scale > MaxDigitsOfADecimal) return null;
        var bound = 1m;
        for (var i = 0; i < precision - scale; i++) bound *= 10m;
        return bound;
    }

    /// <summary>
    /// Whether a <see cref="decimal"/> reads the Decimal128 or Decimal256 cell whose little-endian bytes are
    /// <paramref name="cell"/> without loss, within the column: an unscaled integer of at most
    /// <paramref name="precision"/> digits, and, once trailing zeros are dropped, one below 2^96 with at most
    /// 28 decimals. Apache.Arrow's own reading of a cell past a decimal drops digits until it fits, rounding
    /// or truncating the value, and throws only when the integer part alone is past a decimal; a cell past
    /// its precision, which a builder admits, it reads whole.
    /// </summary>
    internal static bool HoldsCell(ReadOnlySpan<byte> cell, int precision, int scale)
    {
        if (scale <= MaxDigitsOfADecimal && precision > MaxDigitsOfADecimal && ExtendsSignPastInt128(cell))
        {
            var unscaled = BinaryPrimitives.ReadInt128LittleEndian(cell);
            if (unscaled > -DecimalBits && unscaled < DecimalBits) return true;
        }

        var value = new BigInteger(cell, isUnsigned: false, isBigEndian: false);
        return BigInteger.Abs(value) < BigInteger.Pow(10, precision) && HoldsAfterTrailingZeros(value, scale);
    }

    // Whether the bytes past the sixteenth only extend its sign, so the cell is an Int128.
    private static bool ExtendsSignPastInt128(ReadOnlySpan<byte> cell)
    {
        if (cell.Length == 16) return true;
        var sign = (byte)((sbyte)cell[15] >> 7);
        foreach (var b in cell[16..])
            if (b != sign) return false;
        return true;
    }

    // Drops one trailing digit at a time until a decimal has room for the rest: exact only if each was a zero.
    private static bool HoldsAfterTrailingZeros(BigInteger unscaled, int scale)
    {
        var limit = BigInteger.One << 96;
        while (scale > MaxDigitsOfADecimal || BigInteger.Abs(unscaled) >= limit)
        {
            if (scale == 0) return false;
            unscaled = BigInteger.DivRem(unscaled, 10, out var digit);
            if (!digit.IsZero) return false;
            scale--;
        }
        return true;
    }
}
