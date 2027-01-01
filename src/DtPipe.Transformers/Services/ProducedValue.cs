using System.Collections;
using System.Globalization;
using System.Numerics;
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
/// A struct converts each child and a list each element under the child's or the element's own field. A member of the value is the
/// field spelled so, else the one that differs by case alone; two members of one field, and a member with a value no field holds,
/// are refused by their path, and a field no member sets is null.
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
    public static Func<object, object> For(Field field) => For(field, field.Name);

    /// <param name="field">The column, or what it holds at <paramref name="path"/>.</param>
    /// <param name="path">Where a refused member stands from the column: a field after a dot, an element as <c>[]</c>.</param>
    private static Func<object, object> For(Field field, string path)
    {
        switch (field.DataType)
        {
            case StructType s:
                return Struct(field, s, path);
            case ListType l:
                return List(field, l, path);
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
        if (clr == typeof(UInt128))
        {
            return v => v switch
            {
                UInt128 u => u,
                BigInteger b when b.Sign >= 0 && b <= UInt128.MaxValue => (UInt128)b,
                _ => (UInt128)Integer(field, v, Int128.Zero, Int128.MaxValue),
            };
        }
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
    /// <paramref name="column"/> as a script that returns values of <paramref name="clrType"/> writes it: that type's own
    /// field, which declares no width, since the values are the script's, and nullable, since a script may return null. A
    /// type with no field of its own (a struct, a map) keeps the field the column had.
    /// </summary>
    public static PipeColumnInfo Written(PipeColumnInfo column, Type clrType)
        => ArrowTypeMapper.TryGetLogicalType(clrType, out _)
            ? column.Rewritten(ArrowTypeMapper.GetField(column.Name, clrType, isNullable: true))
            : column.Nullable();

    private static string Text(Field field, object value) => value switch
    {
        string s => s,
        bool b => b ? "True" : "False",
        // The shortest spelling that reads back as the same double or float.
        double d => d.ToString("R", Invariant),
        float f => f.ToString("R", Invariant),
        decimal m => m.ToString(Invariant),
        sbyte or short or int or long or byte or ushort or uint or ulong or Int128 or UInt128 or BigInteger
            => ((IFormattable)value).ToString(null, Invariant),
        Guid g => g.ToString("D"),
        DateTime dt => dt.ToString("O", Invariant),
        DateTimeOffset o => o.ToString("O", Invariant),
        DateOnly d => d.ToString("O", Invariant),
        TimeOnly t => t.ToString("O", Invariant),
        TimeSpan s => s.ToString("c", Invariant),
        _ when ValueText.HasNone(value) => throw NoTextFormRefusal(field, value),
        _ => throw Refused(field, value),
    };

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
            BigInteger b => b >= Int128.MinValue && b <= Int128.MaxValue ? (Int128)b : throw Overflow(field),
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
            case double d: return TryShortest(d, out var ofDouble) ? ofDouble : throw Overflow(field);
            case float f: return TryShortest(f.ToString("R", Invariant), float.IsFinite(f), out var ofFloat) ? ofFloat : throw Overflow(field);
            case string s: return TextNumber.TryReadDecimal(s, out var read) ? read : throw Refused(field, value);
            case bool: throw Refused(field, value);
        }
        var n = Integer(field, value, Int128.MinValue, Int128.MaxValue);
        return n >= (Int128)decimal.MinValue && n <= (Int128)decimal.MaxValue ? (decimal)n : throw Overflow(field);
    }

    // The decimal a binary number's shortest spelling writes, every digit of it kept: "R" spells 1e-7 and
    // 1e21 with an exponent, which the decimal reading of a text refuses.
    private static bool TryShortest(string spelling, bool finite, out decimal read)
    {
        read = default;
        return finite && decimal.TryParse(spelling, NumberStyles.Float, Invariant, out read) && TextNumber.KeepsDigits(spelling, read);
    }

    /// <summary>The decimal a double becomes under a decimal column, which is also what a script's number gives back.</summary>
    public static bool TryShortest(double value, out decimal read)
        => TryShortest(value.ToString("R", Invariant), double.IsFinite(value), out read);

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
        string s when TemporalNormalization.TryParseWallClock(s, out var dt) => IsKept(dt.Ticks) ? dt : throw Overflow(field),
        _ => throw Refused(field, value),
    };

    // What a text says below the microsecond the column would drop.
    private static bool IsKept(long ticks) => TemporalUnits.IsWhole(ticks, TimeUnit.Microsecond);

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
        string s when TemporalNormalization.TryParseInstant(s, out var o) => IsKept(o.Ticks) ? o.ToUniversalTime() : throw Overflow(field),
        _ => throw Refused(field, value),
    };

    private static Func<object, object> Struct(Field field, StructType type, string path)
    {
        var names = type.Fields.Select(f => f.Name).ToArray();
        var children = type.Fields.Select(f => For(f, $"{path}.{f.Name}")).ToArray();
        var ranks = new ColumnsByName<int>();
        for (var i = 0; i < names.Length; i++) ranks.Add(names[i], i);

        object Children(IEnumerable<KeyValuePair<string, object?>> members, int count, Member member)
        {
            var values = new object?[names.Length];
            var spelled = 0;
            for (var i = 0; i < names.Length; i++)
            {
                if (member(names[i], out values[i])) spelled++;
            }
            // Nearly every struct has the names of its fields and nothing else: the others alone have their keys read.
            if (spelled < count) Place(members, values);

            var converted = new Dictionary<string, object?>(names.Length, StringComparer.OrdinalIgnoreCase);
            for (var i = 0; i < names.Length; i++)
            {
                try
                {
                    converted[names[i]] = values[i] is { } value and not DBNull ? children[i](value) : null;
                }
                catch (ArrowValueException fault)
                {
                    throw fault.Under(field.Name);
                }
            }
            return converted;
        }

        void Place(IEnumerable<KeyValuePair<string, object?>> members, object?[] values)
        {
            var keys = new string?[names.Length];
            foreach (var (key, value) in members)
            {
                if (!ranks.TryGetValue(key, out var rank))
                {
                    // Null and absent are one thing in a struct: a null that is not written loses nothing.
                    if (value is null or DBNull) continue;
                    throw new InvalidOperationException(
                        $"a script sets '{path}.{key}', and the struct has no such field (it has {string.Join(", ", names.Select(n => $"'{n}'"))}). "
                      + "A script adds no field to a struct: add it in the query or in a SQL step, or leave it out.");
                }
                if (keys[rank] is { } other)
                    throw new InvalidOperationException(
                        $"a script sets both '{path}.{other}' and '{path}.{key}', which differ by case alone, so both are field '{names[rank]}'. "
                      + $"Set it once, as '{names[rank]}'.");
                keys[rank] = key;
                values[rank] = value;
            }
        }

        return v => v switch
        {
            IDictionary<string, object?> map => Children(map, map.Count, map.TryGetValue),
            IReadOnlyDictionary<string, object?> map => Children(map, map.Count, map.TryGetValue),
            _ => throw Refused(field, v),
        };
    }

    private delegate bool Member(string name, out object? value);

    private static Func<object, object> List(Field field, ListType type, string path)
    {
        var element = For(type.ValueField, $"{path}[]");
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

    /// <summary>A column per field of <paramref name="schema"/>.</summary>
    public static ProducedColumn[] For(Schema schema) => [.. schema.FieldsList.Select(For)];

    /// <summary>The batch of the <paramref name="rows"/> rows written to <paramref name="columns"/>, null for none.</summary>
    public static RecordBatch? Batch(Schema schema, ProducedColumn[] columns, int rows)
        => rows == 0 ? null : new RecordBatch(schema, ArrowColumnOperations.BuildAll(columns.Length, rank => columns[rank].Build()), rows);
}
