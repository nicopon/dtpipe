using System.Collections;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Transformers.Services;

/// <summary>
/// How a step that makes a value turns it into the type of the column it lands in: a script of
/// <c>--compute</c>, <c>--expand</c> or <c>--window-script</c>, a generator or a template of <c>--fake</c>.
/// One table for all of them, resolved once per column by <see cref="For"/>. The value comes out as the
/// type <see cref="ArrowTypeMap.GetClrTypeFromField"/> names for the column, or is refused naming the
/// column, never written as null, rounded to fit or parsed by another rule:
/// <list type="bullet">
/// <item>what <see cref="ArrowTypeMap.CompileAppender"/> takes without loss: a wider integer, an integer a
/// double or a float holds exactly, a float to a double, a double to a float at the nearest value;</item>
/// <item>a number whose value is an integer, under an integer column it fits; a fraction is refused;</item>
/// <item>a boolean under an integer column, as 0 or 1; a number under a boolean column is refused;</item>
/// <item>a decimal under a float column, at the nearest value; a double or a float under a decimal column,
/// as the decimal its shortest spelling writes, held to the column's width (<see cref="DecimalWidth"/>);</item>
/// <item>a text under a typed column, read as a type hint reads it: <see cref="TextNumber"/>,
/// <see cref="bool.TryParse(string?, out bool)"/>, <see cref="TemporalNormalization"/>, a canonical UUID; a
/// column no hint names (a date, a time of day, a duration, a binary) reads no text;</item>
/// <item>any other value under a text column, as one invariant spelling: the shortest for a number, ISO 8601
/// for a date or a time; an object or an array is refused, since its text would be a type's name.</item>
/// </list>
/// A struct converts each child and a list each element under the child's or the element's own field.
/// The conversion lives in the step, never in Core: the appender of Core takes a value of the column's type
/// or one that widens to it, and refuses the rest.
/// </summary>
internal static class ProducedValue
{
    private static readonly CultureInfo Invariant = CultureInfo.InvariantCulture;

    /// <summary>
    /// The conversion of a non-null value to the column of <paramref name="field"/>. It throws
    /// <see cref="ArrowValueException"/>, naming the column and the value's type, for a value the column
    /// cannot take.
    /// </summary>
    public static Func<object, object> For(Field field)
    {
        switch (field.DataType)
        {
            case StructType s:
                return Struct(field, s);
            case ListType l:
                return List(field, l);
        }

        var clr = ArrowTypeMap.GetClrTypeFromField(field);
        if (clr == typeof(string)) return v => Text(field, v);
        if (clr == typeof(bool)) return v => Boolean(field, v);
        if (clr == typeof(sbyte)) return v => (sbyte)Integer(field, v, sbyte.MinValue, sbyte.MaxValue);
        if (clr == typeof(short)) return v => (short)Integer(field, v, short.MinValue, short.MaxValue);
        if (clr == typeof(int)) return v => (int)Integer(field, v, int.MinValue, int.MaxValue);
        if (clr == typeof(long)) return v => (long)Integer(field, v, long.MinValue, long.MaxValue);
        if (clr == typeof(byte)) return v => (byte)Integer(field, v, byte.MinValue, byte.MaxValue);
        if (clr == typeof(ushort)) return v => (ushort)Integer(field, v, ushort.MinValue, ushort.MaxValue);
        if (clr == typeof(uint)) return v => (uint)Integer(field, v, uint.MinValue, uint.MaxValue);
        if (clr == typeof(ulong)) return v => (ulong)Integer(field, v, ulong.MinValue, ulong.MaxValue);
        if (clr == typeof(Int128)) return v => Integer(field, v, Int128.MinValue, Int128.MaxValue);
        if (clr == typeof(UInt128)) return v => v is UInt128 u ? u : (UInt128)Integer(field, v, Int128.Zero, Int128.MaxValue);
        if (clr == typeof(float)) return v => Float(field, v);
        if (clr == typeof(double)) return v => Double(field, v);
        if (clr == typeof(decimal))
        {
            var width = DecimalWidth.OfColumn(field);
            return v => width.TryRead(Decimal(field, v), out var read) ? read : throw Overflow(field);
        }
        if (clr == typeof(Guid)) return v => Uuid(field, v);
        if (clr == typeof(byte[]))
        {
            int? width = field.DataType is FixedSizeBinaryType f ? f.ByteWidth : null;
            return v => v is byte[] bytes && (width is null || bytes.Length == width) ? bytes : throw Refused(field, v);
        }
        if (clr == typeof(DateOnly)) return v => v is DateOnly d ? d : throw Refused(field, v);
        if (clr == typeof(TimeOnly)) return v => TimeOfDay(field, v);
        if (clr == typeof(TimeSpan)) return v => v is TimeSpan s ? s : throw Refused(field, v);
        if (clr == typeof(DateTime))
            return field.DataType is TimestampType ? v => WallClock(field, v) : v => Date(field, v);
        if (clr == typeof(DateTimeOffset)) return v => Instant(field, v);

        // A type no step writes from a value: the appender refuses the column before any value reaches here.
        return v => throw Refused(field, v);
    }

    /// <summary>
    /// The row path's conversion to a column it knows by its <see cref="PipeColumnInfo"/>, whose field is the one
    /// the Arrow path builds. A column of CLR type <see cref="object"/>, or of a type with no field of its own (a
    /// struct or a map the row carries as it came), names no field, and its value passes as it is.
    /// </summary>
    public static Func<object, object> ForRow(PipeColumnInfo column)
        => column.ClrType == typeof(object) || !ArrowTypeMapper.TryGetLogicalType(column.ClrType, out _)
            ? static v => v
            : For(ArrowTypeMapper.GetField(column.Name, column.ClrType, isNullable: true, column.Precision, column.Scale));

    /// <summary>
    /// The field of a column a step writes from values of <paramref name="clrType"/>: that type's own field, which
    /// declares no width, since the values are the step's. A type with no field of its own (a struct, a map) keeps
    /// the field the column had.
    /// </summary>
    public static Field WrittenField(PipeColumnInfo column, Type clrType, bool isNullable)
        => ArrowTypeMapper.TryGetLogicalType(clrType, out _)
            ? ArrowTypeMapper.GetField(column.Name, clrType, isNullable)
            : new Field(column.Name, column.Field.DataType, isNullable, column.Field.HasMetadata ? column.Field.Metadata : null);

    /// <summary>Converts each non-null cell of <paramref name="row"/> in place, by its column's conversion.</summary>
    public static void ConvertRow(object?[] row, Func<object, object>[] converters)
    {
        for (var c = 0; c < converters.Length && c < row.Length; c++)
            if (row[c] is { } value and not DBNull)
                row[c] = converters[c](value);
    }

    private static string Text(Field field, object value) => value switch
    {
        string s => s,
        bool b => b ? "True" : "False",
        // The shortest spelling that reads back as the same double or float.
        double d => d.ToString("R", Invariant),
        float f => f.ToString("R", Invariant),
        decimal m => m.ToString(Invariant),
        sbyte or short or int or long or byte or ushort or uint or ulong or Int128 or UInt128
            => ((IFormattable)value).ToString(null, Invariant),
        Guid g => g.ToString("D"),
        DateTime dt => dt.ToString("O", Invariant),
        DateTimeOffset o => o.ToString("O", Invariant),
        DateOnly d => d.ToString("O", Invariant),
        TimeOnly t => t.ToString("O", Invariant),
        TimeSpan s => s.ToString("c", Invariant),
        _ when HasNoTextForm(value) => throw NoTextFormRefusal(field, value),
        _ => throw Refused(field, value),
    };

    /// <summary>
    /// Whether <paramref name="value"/> has no text form: a binary, an object or a collection (a struct and a list
    /// included), whose text would be the name of its type. A text is a sequence of chars to .NET, and is not one.
    /// Every step that writes a value as text refuses these by this one rule.
    /// </summary>
    internal static bool HasNoTextForm(object value) => value is not string and (IDictionary or IEnumerable);

    private static Exception NoTextFormRefusal(Field field, object value) => value is byte[]? Refused(field, value)
        : new InvalidCastException(
            $"Column '{field.Name}' holds text, and the value is an object or an array, whose text would be the name of its type. " +
            "Return JSON.stringify(…) to write it as JSON text.");

    private static bool Boolean(Field field, object value) => value switch
    {
        bool b => b,
        string s when bool.TryParse(s, out var b) => b,
        _ => throw Refused(field, value),
    };

    /// <summary>The value as an integer within [<paramref name="min"/>, <paramref name="max"/>], whatever its type.</summary>
    private static Int128 Integer(Field field, object value, Int128 min, Int128 max)
    {
        Int128? n = value switch
        {
            sbyte i => i,
            short i => i,
            int i => i,
            long i => i,
            byte i => i,
            ushort i => i,
            uint i => i,
            ulong i => i,
            Int128 i => i,
            UInt128 u => u <= (UInt128)Int128.MaxValue ? (Int128)u : throw Overflow(field),
            double d => WholeNumber(d),
            float f => WholeNumber(f),
            decimal m => decimal.Truncate(m) == m ? (Int128)m : null,
            bool b => b ? 1 : 0,
            string s => TextNumber.TryReadInteger(s, out Int128 read) ? read : null,
            _ => throw Refused(field, value),
        };
        if (n is not { } whole) throw Refused(field, value);
        if (whole < min || whole > max) throw Overflow(field);
        return whole;
    }

    // An Int128 holds every whole double up to ±1.7e38.
    private static Int128? WholeNumber(double d)
        => double.IsFinite(d) && Math.Truncate(d) == d && Math.Abs(d) < 1.7e38 ? (Int128)d : null;

    private static float Float(Field field, object value)
    {
        switch (value)
        {
            case float f: return f;
            case double d: return Narrow(field, d);
            case decimal m: return Narrow(field, (double)m);
            case string s: return TextNumber.TryReadFloat(s, out var read) ? read : throw Refused(field, value);
            case bool: throw Refused(field, value);
        }
        // An integer only where a float holds it exactly.
        var n = Integer(field, value, Int128.MinValue, Int128.MaxValue);
        var narrowed = (float)n;
        return (Int128)narrowed == n ? narrowed : throw Overflow(field);
    }

    // The nearest float; a finite double past a float's range is refused rather than written as infinity.
    private static float Narrow(Field field, double d)
    {
        var narrowed = (float)d;
        return float.IsInfinity(narrowed) && double.IsFinite(d) ? throw Overflow(field) : narrowed;
    }

    private static double Double(Field field, object value)
    {
        switch (value)
        {
            case double d: return d;
            case float f: return f;
            case decimal m: return (double)m;
            case string s: return TextNumber.TryReadDouble(s, out var read) ? read : throw Refused(field, value);
            case bool: throw Refused(field, value);
        }
        // An integer only where a double holds it exactly: every one up to 2^53.
        var n = Integer(field, value, Int128.MinValue, Int128.MaxValue);
        var widened = (double)n;
        return (Int128)widened == n ? widened : throw Overflow(field);
    }

    private static decimal Decimal(Field field, object value)
    {
        switch (value)
        {
            case decimal m: return m;
            case double d: return Shortest(field, d.ToString("R", Invariant), double.IsFinite(d));
            case float f: return Shortest(field, f.ToString("R", Invariant), float.IsFinite(f));
            case string s: return TextNumber.TryReadDecimal(s, out var read) ? read : throw Refused(field, value);
            case bool: throw Refused(field, value);
        }
        var n = Integer(field, value, Int128.MinValue, Int128.MaxValue);
        return n >= (Int128)decimal.MinValue && n <= (Int128)decimal.MaxValue ? (decimal)n : throw Overflow(field);
    }

    // The decimal a binary number's shortest spelling writes, every digit of it kept: "R" spells 1e-7 and
    // 1e21 with an exponent, which the decimal reading of a text refuses.
    private static decimal Shortest(Field field, string spelling, bool finite)
        => finite && decimal.TryParse(spelling, NumberStyles.Float, Invariant, out var m) && TextNumber.KeepsDigits(spelling, m)
            ? m
            : throw Overflow(field);

    private static Guid Uuid(Field field, object value) => value switch
    {
        Guid g => g,
        string s when Guid.TryParseExact(s, "D", out var g) => g,
        _ => throw Refused(field, value),
    };

    private static TimeOnly TimeOfDay(Field field, object value) => value switch
    {
        TimeOnly t => t,
        TimeSpan s when TemporalUnits.IsTimeOfDay(s) => TimeOnly.FromTimeSpan(s),
        TimeSpan => throw Overflow(field),
        _ => throw Refused(field, value),
    };

    // A wall clock as the column holds it: a zone-less DateTime stays as it is, one with a kind and an
    // instant become the wall clock of their UTC instant.
    private static DateTime WallClock(Field field, object value) => value switch
    {
        DateTime dt => TemporalNormalization.ToWallClock(TemporalNormalization.ToOffset(dt)),
        DateTimeOffset o => TemporalNormalization.ToWallClock(o),
        string s when TemporalNormalization.TryParseWallClock(s, out var dt) => dt,
        _ => throw Refused(field, value),
    };

    private static DateTime Date(Field field, object value) => value switch
    {
        DateTime dt => dt,
        DateOnly d => d.ToDateTime(TimeOnly.MinValue),
        _ => throw Refused(field, value),
    };

    // An instant in UTC: Arrow keeps no offset per value.
    private static DateTimeOffset Instant(Field field, object value) => value switch
    {
        DateTimeOffset o => o.ToUniversalTime(),
        DateTime dt => TemporalNormalization.ToOffset(dt).ToUniversalTime(),
        string s when TemporalNormalization.TryParseInstant(s, out var o) => o.ToUniversalTime(),
        _ => throw Refused(field, value),
    };

    private static Func<object, object> Struct(Field field, StructType type)
    {
        var names = type.Fields.Select(f => f.Name).ToArray();
        var children = type.Fields.Select(For).ToArray();

        object Children(Func<string, object?> child)
        {
            var converted = new Dictionary<string, object?>(names.Length, StringComparer.OrdinalIgnoreCase);
            for (var i = 0; i < names.Length; i++)
            {
                var value = child(names[i]);
                try
                {
                    converted[names[i]] = value is null or DBNull ? null : children[i](value);
                }
                catch (ArrowValueException fault)
                {
                    throw fault.Under(field.Name);
                }
            }
            return converted;
        }

        return v => v switch
        {
            IDictionary<string, object?> map => Children(name => map.TryGetValue(name, out var value) ? value : null),
            IReadOnlyDictionary<string, object?> map => Children(name => map.TryGetValue(name, out var value) ? value : null),
            _ => throw Refused(field, v),
        };
    }

    private static Func<object, object> List(Field field, ListType type)
    {
        var element = For(type.ValueField);
        return v =>
        {
            // A text is a sequence of chars to .NET: read as one, "x" would write the list [120].
            if (v is string || v is not IEnumerable items) throw Refused(field, v);

            var converted = new List<object?>();
            foreach (var item in items)
            {
                try
                {
                    converted.Add(item is null or DBNull ? null : element(item));
                }
                catch (ArrowValueException fault)
                {
                    throw fault.Under(field.Name);
                }
            }
            return converted;
        };
    }

    private static ArrowValueException Refused(Field field, object value)
        => new(field.Name, field.DataType, value.GetType().Name);

    private static ArrowValueException Overflow(Field field)
        => new(field.Name, field.DataType, nameof(OverflowException));
}

/// <summary>
/// A column a step writes from the values it makes: each value goes through <see cref="ProducedValue"/>,
/// then through the appender of Core, which every writer of a cell shares.
/// </summary>
internal sealed class ProducedColumn
{
    private readonly ArrowAppender _appender;
    private readonly Func<object, object> _convert;

    private ProducedColumn(ArrowAppender appender, Func<object, object> convert)
    {
        _appender = appender;
        _convert = convert;
    }

    /// <exception cref="NotSupportedException">No step writes a column of this type from values.</exception>
    public static ProducedColumn For(Field field)
        => new(ArrowTypeMapper.CreateAppender(field), ProducedValue.For(field));

    public Field Field => _appender.Field;

    public void Append(object? value)
    {
        if (value is null or DBNull)
            _appender.AppendNull();
        else
            _appender.Append(_convert(value));
    }

    public void AppendNull() => _appender.AppendNull();

    public IArrowArray Build() => _appender.Build();
}
