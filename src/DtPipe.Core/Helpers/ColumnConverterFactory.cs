using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Numerics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;

namespace DtPipe.Core.Helpers;

/// <summary>
/// The writers' conversion of a cell into the column it is written to, compiled once per (source type, target column)
/// and called by every path of a database writer, rows and batches alike, so a value gets one answer whatever step came
/// before it. Call <see cref="Build(Type, Type, string, ColumnKeeps, ColumnSpelling)"/> once per column when the writer
/// opens, then invoke the delegate on each cell.
/// <para>
/// A column takes a value it gives back, and refuses any other naming the column: nothing is left for a driver or a
/// server to round, cut or reinterpret. Every pair of types is decided here, one that is not named being refused.
/// </para>
/// <list type="bullet">
///   <item>A text reads by the forms the text readers take (<see cref="TextNumber"/>, <see cref="TemporalNormalization"/>,
///   <see cref="Guid.TryParse(string, out Guid)"/>), and only as what the column keeps: more decimals than its scale,
///   more digits than a binary number gives back, more of a second than its fraction keeps, a time of day in a date
///   column are refused. A binary column takes a text's UTF-8 bytes.</item>
///   <item>A text column takes the text of a value (<see cref="ValueText"/>); bytes have none.</item>
///   <item>A binary number into an exact column (a decimal, an integer) is read at the digits it guarantees, 15 for a
///   double and 7 for a float, every digit of its shortest spelling when the column keeps them all, and refused when
///   even those digits exceed the column's scale.</item>
///   <item>Any other number goes to a number that converts back to it, a boolean being 0 or 1. A binary column takes the
///   nearest number it has of a decimal or of a wider binary number, never an infinity for a number.</item>
///   <item>A timestamp into a date column is its date when its time of day is midnight, refused otherwise; a date into a
///   timestamp column is its midnight. A value with no zone is in UTC where the column holds instants.</item>
///   <item>A time or a timestamp goes to a column that keeps every digit of its second, its own type's included.</item>
///   <item>A UUID and its 16 bytes, big-endian, go to each other's column.</item>
/// </list>
/// A null, a <see cref="DBNull"/> and an empty text into a parsed type are <see cref="DBNull.Value"/>, the contract of an
/// ADO.NET parameter, so a pair that is refused is refused at its first value. A type or a text that does not read as the
/// column is refused with an <see cref="InvalidOperationException"/>, a value the column keeps only in part with a
/// <see cref="ValueNotKeptException"/>, one past the column's range with an <see cref="OverflowException"/>, each naming
/// the column and never quoting the value: a refused cell can hold anything the source holds.
/// </summary>
public static class ColumnConverterFactory
{
    /// <summary>
    /// The conversion of a value of <paramref name="sourceType"/> into the column <paramref name="columnName"/> of
    /// <paramref name="targetType"/>, which keeps <paramref name="keeps"/>. A source of no type, or of
    /// <see cref="object"/>, converts each value by its own type: a text through the text rule, never around it.
    /// </summary>
    public static Func<object?, object?> Build(Type? sourceType, Type targetType, string columnName, ColumnKeeps keeps = default)
        => Build(sourceType, targetType, columnName, keeps, default);

    /// <summary>
    /// The same conversion, whose refusals name the two types as <paramref name="spelling"/> does rather than by their
    /// CLR names.
    /// </summary>
    public static Func<object?, object?> Build(Type? sourceType, Type targetType, string columnName, ColumnKeeps keeps, ColumnSpelling spelling)
    {
        var target = Nullable.GetUnderlyingType(targetType) ?? targetType;
        var source = sourceType is null ? null : Nullable.GetUnderlyingType(sourceType) ?? sourceType;
        return Into(source, new Column(columnName, target, keeps, spelling.NativeType ?? target.Name, spelling.SourceType));
    }

    /// <summary>
    /// What <see cref="Build(Type, Type, string, ColumnKeeps)"/> makes of the values of <paramref name="sourceType"/> in a column of
    /// <paramref name="targetType"/> that keeps <paramref name="keeps"/>, read off the conversion itself.
    /// </summary>
    public static ColumnConversion ConversionOf(Type sourceType, Type targetType, ColumnKeeps keeps = default)
    {
        var source = Nullable.GetUnderlyingType(sourceType) ?? sourceType;
        var target = Nullable.GetUnderlyingType(targetType) ?? targetType;
        // A duration has no text form a reader takes, so every text is refused.
        if (source == typeof(string) && target == typeof(TimeSpan)) return ColumnConversion.None;
        if (Named(source, new Column("", target, keeps, "", null)) is null) return ColumnConversion.None;
        return KeepsEveryValue(source, target, keeps) ? ColumnConversion.Whole : ColumnConversion.ByValue;
    }

    private static bool KeepsEveryValue(Type source, Type target, ColumnKeeps keeps)
    {
        if (target == typeof(decimal) && keeps.Scale is int scale)
            return source == typeof(bool) && keeps.Precision is int precision && precision > scale;
        if (!JudgesValues(source, target, keeps)) return true;

        return target == typeof(string) || source == typeof(bool)
            || (source == typeof(string) || source == typeof(Guid)) && target == typeof(byte[])
            || source == typeof(DateOnly)
            || !CutsFraction(source, keeps) && ((source, target) == (typeof(TimeOnly), typeof(TimeSpan))
                || (source, target) == (typeof(DateTime), typeof(DateTimeOffset)) || (source, target) == (typeof(DateTimeOffset), typeof(DateTime)));
    }

    // The column a conversion writes to: what it keeps, and the names a refusal gives its type and the source's.
    private sealed record Column(string Name, Type Type, ColumnKeeps Keeps, string Native, string? Sent);

    private static Func<object?, object?> Into(Type? source, Column column)
        => Named(source, column) ?? Each(_ => throw NotConverted(column, source!));

    // The conversion of a pair of types, null for one that has none.
    private static Func<object?, object?>? Named(Type? source, Column column)
    {
        var target = column.Type;
        if (source is null || source == typeof(object))
            return ByValueType(column);

        if (target == typeof(decimal) && source == target && column.Keeps.Scale is not null)
            return Each(v => Kept((decimal)v, column));

        if (target == source || target.IsAssignableFrom(source))
            return CutsFraction(source, column.Keeps) ? Each(WholeFraction(source, column)) : static v => v ?? DBNull.Value;

        if (source == typeof(string))
            return FromText(column);

        if (target == typeof(string))
            return ValueText.HasNone(source) ? null : Each(v => ValueText.Of(v) ?? throw NotConverted(column, source));

        if ((source == typeof(double) || source == typeof(float)) && IsExactNumber(target))
            return FromBinaryNumber(column);

        if (IsNumber(source) && IsNumber(target))
            return FromNumber(source, column);

        return Pair(source, column) is { } pair ? Each(pair) : null;
    }

    // The pairs of a date, a moment, a time of day and a UUID that have a conversion; null for one that has none.
    private static Func<object, object>? Pair(Type source, Column column)
    {
        var target = column.Type;
        if (target == typeof(DateOnly))
        {
            if (source == typeof(DateTime)) return v => IntoDate((DateTime)v, column);
            if (source == typeof(DateTimeOffset)) return v => IntoDate(((DateTimeOffset)v).UtcDateTime, column);
        }
        if (target == typeof(DateTime))
        {
            if (source == typeof(DateOnly)) return static v => ((DateOnly)v).ToDateTime(TimeOnly.MinValue);
            if (source == typeof(DateTimeOffset)) return v => Fraction(((DateTimeOffset)v).UtcDateTime, ((DateTimeOffset)v).Ticks, column);
        }
        if (target == typeof(DateTimeOffset))
        {
            if (source == typeof(DateOnly)) return static v => TemporalNormalization.ToOffset(((DateOnly)v).ToDateTime(TimeOnly.MinValue));
            if (source == typeof(DateTime)) return v => Fraction(TemporalNormalization.ToOffset((DateTime)v), ((DateTime)v).Ticks, column);
        }
        if (source == typeof(TimeOnly) && target == typeof(TimeSpan)) return v => Fraction(((TimeOnly)v).ToTimeSpan(), ((TimeOnly)v).Ticks, column);
        if (source == typeof(TimeSpan) && target == typeof(TimeOnly))
            return v => (TimeSpan)v is var span && span >= TimeSpan.Zero && span < TimeSpan.FromDays(1)
                ? Fraction(TimeOnly.FromTimeSpan(span), span.Ticks, column)
                : throw OutOfRange(column);
        if (source == typeof(Guid) && target == typeof(byte[])) return static v => Rfc4122Guid.ToBigEndianBytes((Guid)v);
        if (source == typeof(byte[]) && target == typeof(Guid))
            return v => v is byte[] { Length: 16 } bytes ? Rfc4122Guid.FromBigEndianBytes(bytes) : throw NotConverted(column, source);
        return null;
    }

    private static Func<object?, object?> Each(Func<object, object> convert)
        => v => v is null || v == DBNull.Value ? DBNull.Value : convert(v);

    // The conversion of the type of each value, compiled at the first value of a type and kept while the values bring it.
    private static Func<object?, object?> ByValueType(Column column)
    {
        Type? last = null;
        Func<object?, object?>? convert = null;
        return v =>
        {
            if (v is null || v == DBNull.Value) return DBNull.Value;
            var type = v.GetType();
            if (type != last)
            {
                convert = Into(type, column);
                last = type;
            }
            return convert!(v);
        };
    }

    /// <summary>
    /// Whether a value of <paramref name="sourceType"/> reaches a column of <paramref name="targetType"/> only through
    /// <see cref="Build(Type, Type, string, ColumnKeeps)"/>'s delegate, which a writer then calls on every path, a
    /// batch's included: any pair of different types but a number into one that holds every value of its type, which a
    /// driver converts exactly. A decimal column is always judged, since its width is not its type's.
    /// </summary>
    public static bool JudgesValues(Type sourceType, Type targetType)
    {
        var source = Nullable.GetUnderlyingType(sourceType) ?? sourceType;
        var target = Nullable.GetUnderlyingType(targetType) ?? targetType;
        if (target == source || target.IsAssignableFrom(source)) return false;
        return target == typeof(decimal) || !ArrowWidening.Widens(source, target);
    }

    /// <summary>
    /// <see cref="JudgesValues(Type, Type)"/> for a column that keeps <paramref name="keeps"/>: a time or a timestamp of
    /// the column's own type is judged too where the column keeps fewer digits of a second than the microsecond.
    /// </summary>
    public static bool JudgesValues(Type sourceType, Type targetType, ColumnKeeps keeps)
        => JudgesValues(sourceType, targetType)
            || ((Nullable.GetUnderlyingType(sourceType) ?? sourceType) == (Nullable.GetUnderlyingType(targetType) ?? targetType)
                && CutsFraction(Nullable.GetUnderlyingType(sourceType) ?? sourceType, keeps));

    // Whether a column of the source's own type may cut a fraction of a second. A column of microseconds holds what a
    // source sends, so its values go unjudged.
    private static bool CutsFraction(Type type, ColumnKeeps keeps)
        => keeps.FractionDigits is < 6
            && (type == typeof(DateTime) || type == typeof(DateTimeOffset) || type == typeof(TimeOnly) || type == typeof(TimeSpan));

    private static Func<object, object> WholeFraction(Type type, Column column)
        => type == typeof(DateTime) ? v => Fraction(v, ((DateTime)v).Ticks, column)
            : type == typeof(DateTimeOffset) ? v => Fraction(v, ((DateTimeOffset)v).Ticks, column)
            : type == typeof(TimeOnly) ? v => Fraction(v, ((TimeOnly)v).Ticks, column)
            : v => Fraction(v, ((TimeSpan)v).Ticks, column);

    // Each parsed target: a null, DBNull or empty cell is DBNull; any other text either reads as what the column keeps
    // or is refused. Whitespace alone is not empty. Null for a type no text reads as.
    private static Func<object?, object?>? FromText(Column column)
    {
        var target = column.Type;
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
                : !TextNumber.TryReadDouble(s, out var r) ? Unreadable(column)
                : TextNumber.DoubleHolds(s, out _) ? r
                : throw MoreDigitsThanBinary(column);

        if (target == typeof(float))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : !TextNumber.TryReadFloat(s, out var r) ? Unreadable(column)
                : TextNumber.FloatHolds(s, out _) ? r
                : throw MoreDigitsThanBinary(column);

        if (target == typeof(decimal))
            return v =>
            {
                if (v is not string { Length: > 0 } s) return DBNull.Value;
                if (!TextNumber.HasDecimalForm(s, out var read)) return Unreadable(column);
                if (!TextNumber.KeepsDigits(s, read))
                    throw new ValueNotKeptException(
                        $"Column '{column.Name}' is {column.Native} and the source sends text with more digits than a decimal holds, " +
                        "which the writer does not round: round it in the query.");
                return Kept(read, column);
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
                    _ => Unreadable(column)
                };
            };

        if (target == typeof(DateTime))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseWallClock(s, out var r) ? Fraction(r, r.Ticks, column)
                : Unreadable(column);

        if (target == typeof(DateTimeOffset))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseInstant(s, out var r) ? Fraction(r, r.Ticks, column)
                : Unreadable(column);

        if (target == typeof(DateOnly))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseWallClock(s, out var r) ? IntoDate(r, column)
                : Unreadable(column);

        if (target == typeof(TimeOnly))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : TemporalNormalization.TryParseTimeOfDay(s, out var r) ? Fraction(r, r.Ticks, column)
                : Unreadable(column);

        if (target == typeof(Guid))
            return v => v is not string { Length: > 0 } s ? DBNull.Value
                : Guid.TryParse(s, out var r) ? r
                : Unreadable(column);

        if (target == typeof(byte[]))
            return static v => v is string s ? Encoding.UTF8.GetBytes(s) : DBNull.Value;

        // A duration has no text form a reader takes.
        if (target == typeof(TimeSpan))
            return v => v is not string { Length: > 0 } ? DBNull.Value : Unreadable(column);

        return null;
    }

    // Digits with a sign, as TextNumber reads a whole number; a whole number past the type's range is out of the
    // column's, any other text does not read as one.
    private static Func<object?, object?> Integer<T>(Column column) where T : IBinaryInteger<T>
        => v => v is not string { Length: > 0 } s ? DBNull.Value
            : TextNumber.TryReadInteger<T>(s, out var r) ? r
            : TextNumber.TryReadInteger(s, out BigInteger _) ? throw OutOfRange(column)
            : Unreadable(column);

    // A binary number into an exact column: its shortest spelling when the column keeps every decimal of it, else the
    // digits the type guarantees (the conversion .NET makes, 15 for a double, 7 for a float), refused when the column
    // does not keep those.
    private static Func<object?, object?> FromBinaryNumber(Column column)
    {
        var target = column.Type;
        var scale = target == typeof(decimal) ? column.Keeps.Scale : 0;
        return v =>
        {
            if (v is null || v == DBNull.Value) return DBNull.Value;
            var read = Guaranteed(v, scale, column);
            if (target == typeof(decimal)) return Kept(read, column);
            try { return Whole(read, target); }
            catch (OverflowException) { throw OutOfRange(column); }
        };
    }

    private static decimal Guaranteed(object number, int? scale, Column column)
    {
        var spelling = ((IFormattable)number).ToString("R", CultureInfo.InvariantCulture);
        if (decimal.TryParse(spelling, NumberStyles.Float, CultureInfo.InvariantCulture, out var shortest)
            && TextNumber.KeepsDigits(spelling, shortest)
            && (scale is not int keeps || DecimalWidth.Keeps(shortest, keeps)))
            return shortest;

        decimal guaranteed;
        try { guaranteed = number is float f ? (decimal)f : (decimal)(double)number; }
        catch (OverflowException) { throw OutOfRange(column); }

        if (scale is int kept && !DecimalWidth.Keeps(guaranteed, kept))
            throw new ValueNotKeptException(
                $"Column '{column.Name}' keeps {kept} decimals and the source sends a {number.GetType().Name} with more at the " +
                $"digits it guarantees, which the writer does not round: round it in the query.");
        return guaranteed;
    }

    // A decimal the column keeps: no more decimals than its scale, no more whole digits than its precision leaves.
    private static decimal Kept(decimal value, Column column)
    {
        var keeps = column.Keeps;
        if (keeps.Scale is int scale && !DecimalWidth.Keeps(value, scale))
            throw new ValueNotKeptException(
                $"Column '{column.Name}' keeps {scale} decimals and the source sends a number with more, " +
                "which the writer does not round: round it in the query.");
        if (keeps is { Precision: int precision, Scale: int s } && precision - s < 29
            && Math.Abs(DecimalWidth.Bare(value)) >= Power(precision - s))
            throw new OverflowException(
                $"Column '{column.Name}' keeps {precision - s} whole digits and the source sends a number with more: " +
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

    private static T Fraction<T>(T value, long ticks, Column column)
    {
        if (column.Keeps.FractionDigits is int digits and < 7 && ticks % TicksPer(digits) != 0)
            throw new ValueNotKeptException(
                $"Column '{column.Name}' is {column.Native}, which keeps {digits} digits of a second, and the source sends a time with more, " +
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
    private static DateOnly IntoDate(DateTime moment, Column column)
        => moment.TimeOfDay == TimeSpan.Zero
            ? DateOnly.FromDateTime(moment)
            : throw new ValueNotKeptException(
                $"Column '{column.Name}' is date and the source sends " +
                $"{moment.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture)}, " +
                $"whose time of day the column does not hold and the writer does not drop: cast it in the query, CAST({column.Name} AS DATE).");

    private static bool IsExactNumber(Type type)
        => type == typeof(decimal) || type == typeof(int) || type == typeof(long) || type == typeof(short)
           || type == typeof(sbyte) || type == typeof(byte) || type == typeof(ushort) || type == typeof(uint)
           || type == typeof(ulong) || type == typeof(Int128) || type == typeof(UInt128);

    private static bool IsNumber(Type type)
        => IsExactNumber(type) || type == typeof(double) || type == typeof(float) || type == typeof(bool);

    // A boolean is the number 0 or 1, on either side.
    private static Func<object?, object?> FromNumber(Type source, Column column)
    {
        if (source == typeof(bool))
        {
            var number = Into(typeof(byte), column);
            return v => v is bool set ? number(set ? (byte)1 : (byte)0) : DBNull.Value;
        }
        if (column.Type == typeof(bool))
        {
            var number = Into(source, column with { Type = typeof(byte) });
            return v => number(v) switch { (byte)0 => false, (byte)1 => true, byte => throw NotKept(column), _ => DBNull.Value };
        }
        return (Func<object?, object?>)typeof(ColumnConverterFactory)
            .GetMethod(nameof(Exactly), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(source, column.Type)
            .Invoke(null, [column])!;
    }

    // A number the column gives back: it converts back to the value sent. A binary column takes the nearest number it has
    // of a decimal or of a wider binary number, which only an infinity does not stand for.
    private static Func<object?, object?> Exactly<TSource, TTarget>(Column column)
        where TSource : struct, INumber<TSource>
        where TTarget : struct, INumber<TTarget>
    {
        var nearest = !IsExactNumber(typeof(TTarget)) && (typeof(TSource) == typeof(decimal) || !IsExactNumber(typeof(TSource)));
        return Each(v =>
        {
            var value = (TSource)v;
            TTarget converted;
            try { converted = TTarget.CreateChecked(value); }
            catch (OverflowException) { throw OutOfRange(column); }

            if (nearest)
                return TTarget.IsInfinity(converted) && !TSource.IsInfinity(value) ? throw OutOfRange(column) : converted;
            if (!ConvertsBack(converted, value)) throw NotKept(column);
            return converted is decimal number ? Kept(number, column) : converted;
        });
    }

    private static bool ConvertsBack<TSource, TTarget>(TTarget converted, TSource value)
        where TSource : struct, INumber<TSource>
        where TTarget : struct, INumber<TTarget>
    {
        try { return TSource.CreateChecked(converted) == value; }
        catch (OverflowException) { return false; }
    }

    // The refusals, kept out of the conversions so the per-cell delegates stay small. None quotes the value.
    [DoesNotReturn]
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static object Unreadable(Column column)
        => throw new InvalidOperationException(
            $"Column '{column.Name}' is {column.Native} and the source sends text that does not read as " +
            $"{column.Native}, which the writer does not convert: convert it in the query.");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static InvalidOperationException NotConverted(Column column, Type source)
        => new($"Column '{column.Name}' is {column.Native} and the source sends {column.Sent ?? source.Name}, " +
               $"which the writer does not convert: convert it in the query to {KindOf(column.Type)}.");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ValueNotKeptException NotKept(Column column)
        => new($"Column '{column.Name}' is {column.Native} and would keep only a part of a value of the source: " +
               "round or cast it in the query.");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ValueNotKeptException MoreDigitsThanBinary(Column column)
        => new($"Column '{column.Name}' is {column.Native} and the source sends text with more digits than a {column.Native} gives back, " +
               "which the writer does not round: round it in the query, or write it to a decimal column.");

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static OverflowException OutOfRange(Column column)
        => new($"Column '{column.Name}' is {column.Native} and the source sends a value past its range: write it to a wider column.");

    // The kind of type a cast in the query reaches, named in no dialect: the writer does not know the source's.
    private static string KindOf(Type type)
        => type == typeof(string) ? "text"
            : type == typeof(byte[]) ? "a binary type"
            : type == typeof(Guid) ? "a UUID type"
            : type == typeof(DateOnly) ? "a date type"
            : type == typeof(DateTime) || type == typeof(DateTimeOffset) ? "a timestamp type"
            : type == typeof(TimeOnly) || type == typeof(TimeSpan) ? "a time type"
            : type == typeof(bool) ? "a boolean type"
            : type == typeof(decimal) ? "a decimal type"
            : IsNumber(type) ? "a numeric type"
            : "the type of the column";
}
