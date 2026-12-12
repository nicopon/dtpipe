using Apache.Arrow.Serialization.Mapping;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;

namespace DtPipe.Core.Helpers;

/// <summary>
/// The writers' conversion of a cell into the column it is written to, compiled once per (source type, target column)
/// and called by every path of a database writer, rows and batches alike, so a value gets one answer whatever step came
/// before it. Call <see cref="Build"/> once per column when the writer opens, then invoke the delegate on each cell.
/// <para>
/// Where a value can reach a column of another type with a part lost, the conversion is exact: it writes what the
/// column keeps whole and refuses the rest naming the column, never leaving a driver or a server to round it.
/// </para>
/// <list type="bullet">
///   <item>A text reads by the forms the text readers take (<see cref="TextNumber"/>, <see cref="TemporalNormalization"/>,
///   <see cref="Guid.TryParse(string, out Guid)"/>), and only as what the column keeps: more decimals than its scale,
///   more digits than a binary number gives back, more of a second than its fraction keeps, a time of day in a date
///   column are refused. A binary column takes a text's UTF-8 bytes.</item>
///   <item>A binary number into an exact column (a decimal, an integer) is read at the digits it guarantees, 15 for a
///   double and 7 for a float, every digit of its shortest spelling when the column keeps them all, and refused when
///   even those digits exceed the column's scale.</item>
///   <item>A timestamp into a date column is its date when its time of day is midnight, refused otherwise.</item>
/// </list>
/// Any other pair converts as <see cref="ValueConverter.ConvertValue"/> does. A null, a <see cref="DBNull"/> and an
/// empty text into a parsed type are <see cref="DBNull.Value"/>, the contract of an ADO.NET parameter. A text that does
/// not read as the column is refused with an <see cref="InvalidOperationException"/>, one the column keeps only in part
/// with a <see cref="ValueNotKeptException"/>, one past the column's range with an <see cref="OverflowException"/>, each
/// naming the column and never quoting the text: a refused cell can hold anything the source holds.
/// </summary>
public static class ColumnConverterFactory
{
    /// <summary>
    /// The conversion of a value of <paramref name="sourceType"/> into the column <paramref name="columnName"/> of
    /// <paramref name="targetType"/>, which keeps <paramref name="keeps"/>. A source of no type, or of
    /// <see cref="object"/>, converts each value by its own type: a text through the text rule, never around it.
    /// </summary>
    public static Func<object?, object?> Build(Type? sourceType, Type targetType, string columnName, ColumnKeeps keeps = default)
    {
        var target = Nullable.GetUnderlyingType(targetType) ?? targetType;
        var source = sourceType is null ? null : Nullable.GetUnderlyingType(sourceType) ?? sourceType;

        if (source is null || source == typeof(object))
            return ByValueType(target, columnName, keeps);

        if (target == source || target.IsAssignableFrom(source))
            return static v => v ?? DBNull.Value;

        if (source == typeof(string))
            return FromText(target, columnName, keeps);

        if ((source == typeof(double) || source == typeof(float)) && IsExactNumber(target))
            return FromBinaryNumber(target, columnName, keeps);

        if ((source == typeof(DateTime) || source == typeof(DateTimeOffset)) && target == typeof(DateOnly))
            return v => v is null || v == DBNull.Value ? DBNull.Value
                : IntoDate(v is DateTimeOffset instant ? instant.UtcDateTime : (DateTime)v, columnName);

        return v => v is null || v == DBNull.Value
            ? DBNull.Value
            : ValueConverter.ConvertValue(v, target, columnName);
    }

    // The conversion of the type of each value, compiled at the first value of a type and kept while the values bring it.
    private static Func<object?, object?> ByValueType(Type target, string column, ColumnKeeps keeps)
    {
        Type? last = null;
        Func<object?, object?>? convert = null;
        return v =>
        {
            if (v is null || v == DBNull.Value) return DBNull.Value;
            var type = v.GetType();
            if (type != last)
            {
                convert = Build(type, target, column, keeps);
                last = type;
            }
            return convert!(v);
        };
    }

    /// <summary>
    /// Whether a value of <paramref name="sourceType"/> reaches a column of <paramref name="targetType"/> only through
    /// a judgement of the value (a text into a typed column, a binary number into an exact one, a timestamp into a date),
    /// which a writer then hands to <see cref="Build"/>'s delegate on every path, a batch's included.
    /// </summary>
    public static bool JudgesValues(Type sourceType, Type targetType)
    {
        var source = Nullable.GetUnderlyingType(sourceType) ?? sourceType;
        var target = Nullable.GetUnderlyingType(targetType) ?? targetType;
        if (target == source || target.IsAssignableFrom(source)) return false;
        return source == typeof(string)
               || ((source == typeof(double) || source == typeof(float)) && IsExactNumber(target))
               || ((source == typeof(DateTime) || source == typeof(DateTimeOffset)) && target == typeof(DateOnly));
    }

    // Each parsed target: a null, DBNull or empty cell is DBNull; any other text either reads as what the column keeps
    // or is refused. Whitespace alone is not empty.
    private static Func<object?, object?> FromText(Type target, string column, ColumnKeeps keeps)
    {
        if (target == typeof(int)) return Integer<int>(column);
        if (target == typeof(long)) return Integer<long>(column);
        if (target == typeof(short)) return Integer<short>(column);
        if (target == typeof(sbyte)) return Integer<sbyte>(column);
        if (target == typeof(byte)) return Integer<byte>(column);
        if (target == typeof(ushort)) return Integer<ushort>(column);
        if (target == typeof(uint)) return Integer<uint>(column);
        if (target == typeof(ulong)) return Integer<ulong>(column);
        if (target == typeof(Int128)) return Integer<Int128>(column);
        if (target == typeof(UInt128)) return Integer<UInt128>(column);

        if (target == typeof(double))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : !TextNumber.TryReadDouble(s, out var r) ? Unreadable(column, target)
                : TextNumber.DoubleHolds(s, out _) ? r
                : throw MoreDigitsThanBinary(column, target);

        if (target == typeof(float))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : !TextNumber.TryReadFloat(s, out var r) ? Unreadable(column, target)
                : TextNumber.FloatHolds(s, out _) ? r
                : throw MoreDigitsThanBinary(column, target);

        if (target == typeof(decimal))
            return v =>
            {
                if (v is not string { Length: > 0 } s) return DBNull.Value;
                if (!TextNumber.HasDecimalForm(s, out var read)) return Unreadable(column, target);
                if (!TextNumber.KeepsDigits(s, read))
                    throw new ValueNotKeptException(
                        $"Column '{column}' is Decimal and the source sends text with more digits than a decimal holds, " +
                        "which the writer does not round: round it in the query.");
                return Kept(read, column, keeps);
            };

        if (target == typeof(bool))
            return v =>
            {
                if (v is not string { Length: > 0 } s) return DBNull.Value;
                if (bool.TryParse(s, out var b)) return b;
                return s switch
                {
                    "1" or "yes" or "true" => true,
                    "0" or "no" or "false" => false,
                    _ => Unreadable(column, target)
                };
            };

        if (target == typeof(DateTime))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseWallClock(s, out var r) ? Fraction(r, r.Ticks, column, keeps)
                : Unreadable(column, target);

        if (target == typeof(DateTimeOffset))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseInstant(s, out var r) ? Fraction(r, r.Ticks, column, keeps)
                : Unreadable(column, target);

        if (target == typeof(DateOnly))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseWallClock(s, out var r) ? IntoDate(r, column)
                : Unreadable(column, target);

        if (target == typeof(TimeOnly))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseTimeOfDay(s, out var r) ? Fraction(r, r.Ticks, column, keeps)
                : Unreadable(column, target);

        if (target == typeof(Guid))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : Guid.TryParse(s, out var r) ? r
                : Unreadable(column, target);

        if (target == typeof(byte[]))
            return static v => v is string s ? Encoding.UTF8.GetBytes(s) : DBNull.Value;

        // A duration has no text form a reader takes.
        if (target == typeof(TimeSpan))
            return v => v is not string { Length: > 0 } ? DBNull.Value : Unreadable(column, target);

        return v => v is null || v == DBNull.Value
            ? DBNull.Value
            : ValueConverter.ConvertValue(v, target, column);
    }

    // Digits with a sign, as TextNumber reads a whole number; a whole number past the type's range is out of the
    // column's, any other text does not read as one.
    private static Func<object?, object?> Integer<T>(string column) where T : IBinaryInteger<T>
        => v => v is not string { Length: > 0 } s ? DBNull.Value
            : TextNumber.TryReadInteger<T>(s, out var r) ? r
            : TextNumber.TryReadInteger(s, out BigInteger _) ? throw OutOfRange(column, typeof(T))
            : Unreadable(column, typeof(T));

    // A binary number into an exact column: its shortest spelling when the column keeps every decimal of it, else the
    // digits the type guarantees (the conversion .NET makes, 15 for a double, 7 for a float), refused when the column
    // does not keep those.
    private static Func<object?, object?> FromBinaryNumber(Type target, string column, ColumnKeeps keeps)
    {
        var scale = target == typeof(decimal) ? keeps.Scale : 0;
        return v =>
        {
            if (v is null || v == DBNull.Value) return DBNull.Value;
            var read = Guaranteed(v, scale, column, target);
            if (target == typeof(decimal)) return Kept(read, column, keeps);
            try { return Whole(read, target); }
            catch (OverflowException) { throw OutOfRange(column, target); }
        };
    }

    private static decimal Guaranteed(object number, int? scale, string column, Type target)
    {
        var spelling = ((IFormattable)number).ToString("R", CultureInfo.InvariantCulture);
        if (decimal.TryParse(spelling, NumberStyles.Float, CultureInfo.InvariantCulture, out var shortest)
            && TextNumber.KeepsDigits(spelling, shortest)
            && (scale is not int keeps || DecimalWidth.Keeps(shortest, keeps)))
            return shortest;

        decimal guaranteed;
        try { guaranteed = number is float f ? (decimal)f : (decimal)(double)number; }
        catch (OverflowException) { throw OutOfRange(column, target); }

        if (scale is int kept && !DecimalWidth.Keeps(guaranteed, kept))
            throw new ValueNotKeptException(
                $"Column '{column}' keeps {kept} decimals and the source sends a {number.GetType().Name} with more at the " +
                $"digits it guarantees, which the writer does not round: round it in the query.");
        return guaranteed;
    }

    // A decimal the column keeps: no more decimals than its scale, no more whole digits than its precision leaves.
    private static decimal Kept(decimal value, string column, ColumnKeeps keeps)
    {
        if (keeps.Scale is int scale && !DecimalWidth.Keeps(value, scale))
            throw new ValueNotKeptException(
                $"Column '{column}' keeps {scale} decimals and the source sends a number with more, " +
                "which the writer does not round: round it in the query.");
        if (keeps is { Precision: int precision, Scale: int s } && precision - s < 29
            && Math.Abs(DecimalWidth.Bare(value)) >= Power(precision - s))
            throw new OverflowException(
                $"Column '{column}' keeps {precision - s} whole digits and the source sends a number with more: " +
                "write it to a wider column.");
        return value;
    }

    private static decimal Power(int digits)
    {
        var power = 1m;
        for (var i = 0; i < digits; i++) power *= 10m;
        return power;
    }

    // A whole number, which Guaranteed has made sure of, as the integer type of the column.
    private static object Whole(decimal read, Type target)
    {
        if (target == typeof(Int128)) return (Int128)read;
        if (target == typeof(UInt128)) return (UInt128)read;
        return Convert.ChangeType(read, target, CultureInfo.InvariantCulture);
    }

    private static T Fraction<T>(T value, long ticks, string column, ColumnKeeps keeps)
    {
        if (keeps.FractionDigits is int digits and < 7 && ticks % TicksPer(digits) != 0)
            throw new ValueNotKeptException(
                $"Column '{column}' keeps {digits} digits of a second and the source sends a time with more, " +
                "which the writer does not cut: round it in the query.");
        return value;
    }

    private static long TicksPer(int digits)
    {
        var ticks = 1L;
        for (var i = digits; i < 7; i++) ticks *= 10;
        return ticks;
    }

    // A date column keeps a moment's date and nothing of its time of day. The moment is quoted: it is a timestamp, not
    // free text, and its time of day is what the person has to correct.
    private static DateOnly IntoDate(DateTime moment, string column)
        => moment.TimeOfDay == TimeSpan.Zero
            ? DateOnly.FromDateTime(moment)
            : throw new ValueNotKeptException(
                $"Column '{column}' is date and the source sends " +
                $"{moment.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture)}, " +
                $"whose time of day the column does not hold and the writer does not drop: cast it in the query, CAST({column} AS DATE).",
                moment);

    private static bool IsExactNumber(Type type)
        => type == typeof(decimal) || type == typeof(int) || type == typeof(long) || type == typeof(short)
           || type == typeof(sbyte) || type == typeof(byte) || type == typeof(ushort) || type == typeof(uint)
           || type == typeof(ulong) || type == typeof(Int128) || type == typeof(UInt128);

    // Kept out of the parse lambdas so the per-cell delegate stays small. The value is not quoted.
    [DoesNotReturn]
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static object Unreadable(string columnName, Type target)
        => throw new InvalidOperationException(
            $"Column '{columnName}' is {target.Name} and the source sends text that does not read as " +
            $"{target.Name}, which the writer does not convert: convert it in the query.");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ValueNotKeptException MoreDigitsThanBinary(string column, Type target)
        => new($"Column '{column}' is {target.Name} and the source sends text with more digits than a {target.Name} gives back, " +
               "which the writer does not round: round it in the query, or write it to a decimal column.");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static OverflowException OutOfRange(string column, Type target)
        => new($"Column '{column}' is {target.Name} and the source sends a number past its range: write it to a wider column.");
}
