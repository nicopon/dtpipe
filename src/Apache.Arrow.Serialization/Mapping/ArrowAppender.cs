using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Apache.Arrow.Serialization.Reflection;
using Apache.Arrow.Types;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>
/// One column being written: its builder, and the rule a CLR value meets to enter it, resolved once from the
/// column's <see cref="Field"/> by <see cref="ArrowTypeMap.CompileAppender"/>. A value enters when it is of the
/// type <see cref="ArrowTypeMap.GetClrTypeFromField"/> names for the field, or when it widens to it without loss:
/// <list type="bullet">
/// <item>an integer to a wider integer of the same sign, an unsigned one to a wider signed one, any integer to
/// a decimal, and an integer to a <see cref="double"/> that holds it exactly;</item>
/// <item>a <see cref="float"/> to a <see cref="double"/>, and a <see cref="double"/> to a <see cref="float"/>
/// at the nearest value, a finite one past its range being refused rather than written as infinity;</item>
/// <item>a decimal whose only digits past the column's scale are trailing zeros (<see cref="DecimalWidth"/>);</item>
/// <item>a <see cref="DateOnly"/> to a date, a <see cref="TimeOnly"/> or a <see cref="TimeSpan"/> from
/// midnight under 24 hours to a time of day, a <see cref="TimeSpan"/> to a duration, a <see cref="DateTime"/>
/// or a <see cref="DateTimeOffset"/> to a timestamp (<see cref="TemporalNormalization"/>), what lies below the
/// column's unit dropped toward zero (<see cref="TemporalUnits"/>).</item>
/// </list>
/// Any other value is refused with an <see cref="ArrowValueException"/> naming the column: never written as
/// null, rounded, truncated past the rule above, or read from a text. A struct takes an
/// <see cref="IDictionary{TKey, TValue}"/> or an <see cref="IReadOnlyDictionary{TKey, TValue}"/> of string
/// keys, a list any sequence that is not a text, and each child or element meets its own field's rule.
/// </summary>
/// <remarks>
/// <see cref="ArrowTypeMap.CompileValueReader"/> is the reading this mirrors: a value it reads from a column
/// appends back to the same value. Every writer of a cell from a CLR value goes through here, so a cell is
/// written alike whichever step hands it on: a rule copied into one caller drifted from the others unseen.
/// </remarks>
public sealed class ArrowAppender : IArrowArrayBuilder
{
    private readonly Action<object> _append;
    private readonly Action _appendNull;
    private readonly Func<IArrowArray> _build;
    private readonly Func<int> _length;
    private Action<int>? _reserve;

    private ArrowAppender(Field field, Action<object> append, Action appendNull, Func<IArrowArray> build, Func<int> length)
    {
        Field = field;
        _append = append;
        _appendNull = appendNull;
        _build = build;
        _length = length;
    }

    /// <summary>The column this appender writes, whose name a refusal carries.</summary>
    public Field Field { get; }

    /// <summary>How many cells have been appended.</summary>
    public int Length => _length();

    /// <summary>
    /// Appends one cell: null for a null or <see cref="DBNull"/>, else the value under the column's rule.
    /// </summary>
    /// <exception cref="ArrowValueException">The column cannot take the value.</exception>
    public void Append(object? value)
    {
        if (value is null || value is DBNull)
        {
            _appendNull();
            return;
        }

        try
        {
            _append(value);
        }
        catch (Exception fault) when (ArrowValueException.IsValueFault(fault))
        {
            throw new ArrowValueException(Field.Name, Field.DataType, fault.GetType().Name);
        }
    }

    /// <summary>Appends a null cell.</summary>
    public void AppendNull() => _appendNull();

    /// <summary>
    /// Makes room for <paramref name="rows"/> cells before they are appended, so a batch of known size grows
    /// its buffers once. A column whose builder cannot reserve ignores it.
    /// </summary>
    public void Reserve(int rows) => _reserve?.Invoke(rows);

    /// <summary>The column as an array. Call it once: the appender is spent after it.</summary>
    public IArrowArray Build() => _build();

    /// <summary>Whether a column of <paramref name="type"/> has an appender, its children and elements included.</summary>
    internal static bool Supports(IArrowType type) => type switch
    {
        StructType s => s.Fields.All(f => Supports(f.DataType)),
        // A map derives from a list, and is not one.
        MapType => false,
        ListType l => Supports(l.ValueDataType),
        // The narrow decimals derive from FixedSizeBinaryType, and have no builder here.
        Decimal32Type or Decimal64Type => false,
        _ => type.TypeId is ArrowTypeId.Boolean
            or ArrowTypeId.Int8 or ArrowTypeId.Int16 or ArrowTypeId.Int32 or ArrowTypeId.Int64
            or ArrowTypeId.UInt8 or ArrowTypeId.UInt16 or ArrowTypeId.UInt32 or ArrowTypeId.UInt64
            or ArrowTypeId.Float or ArrowTypeId.Double
            or ArrowTypeId.String or ArrowTypeId.Binary or ArrowTypeId.FixedSizedBinary
            or ArrowTypeId.Decimal128 or ArrowTypeId.Decimal256
            or ArrowTypeId.Date32 or ArrowTypeId.Date64 or ArrowTypeId.Time32 or ArrowTypeId.Time64
            or ArrowTypeId.Timestamp or ArrowTypeId.Duration
    };

    internal static ArrowAppender For(Field field)
    {
        if (field is null) throw new ArgumentNullException(nameof(field));
        if (!Supports(field.DataType))
            throw new NotSupportedException(
                $"Column '{field.Name}' is {ArrowTypeMap.Spell(field.DataType)}, which no step writes from a value: cast it at the source, or in a SQL step.");

        if (field.HasMetadata && ArrowExtensionInfo.TryRead(field, out var ext))
        {
            if (ext.Is("arrow.uuid") && field.DataType is FixedSizeBinaryType { ByteWidth: 16 })
                return FixedWidth(field, 16, v => v is Guid g ? ArrowTypeMap.ToArrowUuidBytes(g) : null);

            if (ext.Is("arrow.bool8") && field.DataType is Int8Type)
            {
                var bool8 = new Int8Array.Builder();
                return Of(field, bool8, v => bool8.Append(v is bool b ? (sbyte)(b ? 1 : 0) : Refuse<sbyte>(field, v)),
                    () => bool8.AppendNull(), () => bool8.Build());
            }

            if (ext.Is("arrow.opaque") && field.DataType is FixedSizeBinaryType { ByteWidth: 16 } &&
                ArrowOpaqueCodec.DecodedType(ext.VendorName, ext.TypeName) is { } decoded)
            {
                if (decoded == typeof(Int128))
                    return FixedWidth(field, 16, v => SignedInt128(v) is { } n ? ArrowOpaqueCodec.Encode(n) : null);
                if (decoded == typeof(UInt128))
                    return FixedWidth(field, 16, v => UnsignedInt128(v) is { } n ? ArrowOpaqueCodec.Encode(n) : null);
            }
        }

        return field.DataType switch
        {
            BooleanType => Boolean(field),
            Int8Type => Cells(field, new Int8Array.Builder(), (b, v) => b.Append(v switch
            {
                sbyte n => n,
                _ => Refuse<sbyte>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            Int16Type => Cells(field, new Int16Array.Builder(), (b, v) => b.Append(v switch
            {
                short n => n,
                sbyte n => n,
                byte n => n,
                _ => Refuse<short>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            Int32Type => Cells(field, new Int32Array.Builder(), (b, v) => b.Append(v switch
            {
                int n => n,
                short n => n,
                sbyte n => n,
                byte n => n,
                ushort n => n,
                _ => Refuse<int>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            Int64Type => Cells(field, new Int64Array.Builder(), (b, v) => b.Append(v switch
            {
                long n => n,
                int n => n,
                short n => n,
                sbyte n => n,
                byte n => n,
                ushort n => n,
                uint n => n,
                _ => Refuse<long>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            UInt8Type => Cells(field, new UInt8Array.Builder(), (b, v) => b.Append(v switch
            {
                byte n => n,
                _ => Refuse<byte>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            UInt16Type => Cells(field, new UInt16Array.Builder(), (b, v) => b.Append(v switch
            {
                ushort n => n,
                byte n => n,
                _ => Refuse<ushort>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            UInt32Type => Cells(field, new UInt32Array.Builder(), (b, v) => b.Append(v switch
            {
                uint n => n,
                ushort n => n,
                byte n => n,
                _ => Refuse<uint>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            UInt64Type => Cells(field, new UInt64Array.Builder(), (b, v) => b.Append(v switch
            {
                ulong n => n,
                uint n => n,
                ushort n => n,
                byte n => n,
                _ => Refuse<ulong>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            FloatType => Cells(field, new FloatArray.Builder(), (b, v) => b.Append(v switch
            {
                float f => f,
                double d => ToFloat(field, d),
                _ => Refuse<float>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            DoubleType => Cells(field, new DoubleArray.Builder(), (b, v) => b.Append(ToDouble(field, v)), b => b.AppendNull(), b => b.Build()),
            StringType => Text(field),
            BinaryType => Binary(field),
            // Before FixedSizeBinaryType, which both decimal types derive from.
            Decimal128Type t => Decimal(field, t.Scale, new Decimal128Array.Builder(t), (b, d) => b.Append(d), b => b.AppendNull(), b => b.Build()),
            Decimal256Type t => Decimal(field, t.Scale, new Decimal256Array.Builder(t), (b, d) => b.Append(d), b => b.AppendNull(), b => b.Build()),
            FixedSizeBinaryType t => FixedWidth(field, t.ByteWidth, v => v is byte[] bytes && bytes.Length == t.ByteWidth ? bytes : null),
            Date32Type => Cells(field, new Date32Array.Builder(), (b, v) => b.Append(v switch
            {
                DateOnly d => d,
                _ => Refuse<DateOnly>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            // A Date64 holds a date: the builder keeps a DateTime's date and drops its time of day.
            Date64Type => Cells(field, new Date64Array.Builder(), (b, v) => b.Append(v switch
            {
                DateTime d => d,
                DateOnly d => d.ToDateTime(TimeOnly.MinValue),
                _ => Refuse<DateTime>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            // The builder counts from the epoch toward zero at the column's unit.
            TimestampType t => Cells(field, new TimestampArray.Builder(t), (b, v) => b.Append(v switch
            {
                DateTimeOffset o => o,
                DateTime d => TemporalNormalization.ToOffset(d),
                _ => Refuse<DateTimeOffset>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            DurationType t => Cells(field, new DurationArray.Builder(t), (b, v) => b.Append(v switch
            {
                TimeSpan s => TemporalUnits.FromTicks(s, t.Unit),
                _ => Refuse<long>(field, v)
            }), b => b.AppendNull(), b => b.Build()),
            Time32Type t => Cells(field, new Time32Array.Builder(t), (b, v) => b.Append((int)TemporalUnits.FromTicks(TimeOfDay(field, v), t.Unit)),
                b => b.AppendNull(), b => b.Build()),
            Time64Type t => Cells(field, new Time64Array.Builder(t), (b, v) => b.Append(TemporalUnits.FromTicks(TimeOfDay(field, v), t.Unit)),
                b => b.AppendNull(), b => b.Build()),
            StructType t => Struct(field, t),
            ListType t => List(field, t),
            _ => throw new NotSupportedException($"Column '{field.Name}' is {ArrowTypeMap.Spell(field.DataType)}, which no step writes from a value.")
        };
    }

    private static ArrowAppender Of<TBuilder>(Field field, TBuilder builder, Action<object> append, Action appendNull, Func<IArrowArray> build)
        where TBuilder : IArrowArrayBuilder
        => new(field, append, appendNull, build, () => builder.Length)
        {
            _reserve = builder is IArrowArrayBuilder<IArrowArray, IArrowArrayBuilder<IArrowArray>> reservable
                ? rows => reservable.Reserve(rows)
                : null
        };

    // Any builder whose cells are fixed-width numbers, dates or times: one value in, one cell out.
    private static ArrowAppender Cells<TBuilder>(Field field, TBuilder builder, Action<TBuilder, object> append, Action<TBuilder> appendNull, Func<TBuilder, IArrowArray> build)
        where TBuilder : IArrowArrayBuilder
        => Of(field, builder, v => append(builder, v), () => appendNull(builder), () => build(builder));

    private static ArrowAppender Boolean(Field field)
    {
        var builder = new BooleanArray.Builder();
        return Of(field, builder, v => builder.Append(v is bool b ? b : Refuse<bool>(field, v)), () => builder.AppendNull(), () => builder.Build());
    }

    private static ArrowAppender Text(Field field)
    {
        var builder = new StringArray.Builder();
        return Of(field, builder, v => builder.Append(v as string ?? Refuse<string>(field, v)), () => builder.AppendNull(), () => builder.Build());
    }

    private static ArrowAppender Binary(Field field)
    {
        var builder = new BinaryArray.Builder();
        return Of(field, builder, v => builder.Append((v as byte[] ?? Refuse<byte[]>(field, v)).AsSpan()), () => builder.AppendNull(), () => builder.Build());
    }

    /// <summary>A fixed-width column; <paramref name="bytes"/> gives a value's cells, or null for a value it refuses.</summary>
    private static ArrowAppender FixedWidth(Field field, int width, Func<object, byte[]?> bytes)
    {
        var builder = new FixedSizeBinaryArrayBuilder(width);
        return Of(field, builder, v => builder.Append(bytes(v) ?? Refuse<byte[]>(field, v)), () => builder.AppendNull(), () => builder.Build());
    }

    private static ArrowAppender Decimal<TBuilder>(Field field, int scale, TBuilder builder, Action<TBuilder, decimal> append, Action<TBuilder> appendNull, Func<TBuilder, IArrowArray> build)
        where TBuilder : IArrowArrayBuilder
    {
        var width = DecimalWidth.OfColumn(field);
        return Of(field, builder, v =>
        {
            var value = v switch
            {
                decimal d => d,
                long n => n,
                int n => n,
                short n => n,
                sbyte n => n,
                ulong n => n,
                uint n => n,
                ushort n => n,
                byte n => n,
                _ => Refuse<decimal>(field, v)
            };
            // A builder counts no digits before the point: past the width, the value would be written whole.
            if (!width.TryRead(value, out _))
                throw new ArrowValueException(field.Name, field.DataType, nameof(OverflowException));
            append(builder, DecimalWidth.ForBuilder(value, scale));
        }, () => appendNull(builder), () => build(builder));
    }

    private static ArrowAppender Struct(Field field, StructType type)
    {
        var children = type.Fields.Select(For).ToArray();
        var names = type.Fields.Select(f => f.Name).ToArray();
        var validity = new ArrowBuffer.BitmapBuilder();
        var nulls = 0;

        void AppendChildren(Func<string, object?> child)
        {
            for (var i = 0; i < children.Length; i++)
            {
                try
                {
                    children[i].Append(child(names[i]));
                }
                catch (ArrowValueException fault)
                {
                    throw fault.Under(field.Name);
                }
            }
        }

        return new ArrowAppender(field,
            v =>
            {
                switch (v)
                {
                    case IDictionary<string, object?> map:
                        AppendChildren(name => map.TryGetValue(name, out var value) ? value : null);
                        break;
                    case IReadOnlyDictionary<string, object?> map:
                        AppendChildren(name => map.TryGetValue(name, out var value) ? value : null);
                        break;
                    default:
                        Refuse<object>(field, v);
                        break;
                }
                validity.Append(true);
            },
            () =>
            {
                foreach (var child in children) child.AppendNull();
                validity.Append(false);
                nulls++;
            },
            () =>
            {
                var length = validity.Length;
                var arrays = children.Select(c => c.Build()).ToArray();
                return new StructArray(type, length, arrays, validity.Build(), nulls);
            },
            () => validity.Length);
    }

    private static ArrowAppender List(Field field, ListType type)
    {
        var item = For(type.ValueField);
        var offsets = new ArrowBuffer.Builder<int>();
        var validity = new ArrowBuffer.BitmapBuilder();
        var nulls = 0;
        offsets.Append(0);

        return new ArrowAppender(field,
            v =>
            {
                // A text is a sequence of chars to .NET: read as one, "x" would write the list [120].
                if (v is string || v is not IEnumerable items)
                {
                    Refuse<object>(field, v);
                    return;
                }

                foreach (var element in items)
                {
                    try
                    {
                        item.Append(element);
                    }
                    catch (ArrowValueException fault)
                    {
                        throw fault.Under(field.Name);
                    }
                }
                offsets.Append(item.Length);
                validity.Append(true);
            },
            () =>
            {
                offsets.Append(item.Length);
                validity.Append(false);
                nulls++;
            },
            () =>
            {
                var length = validity.Length;
                return new ListArray(type, length, offsets.Build(), item.Build(), validity.Build(), nulls);
            },
            () => validity.Length);
    }

    private static double ToDouble(Field field, object value) => value switch
    {
        double d => d,
        float f => f,
        int n => n,
        short n => n,
        sbyte n => n,
        byte n => n,
        ushort n => n,
        uint n => n,
        // A 64-bit integer only where a double holds it exactly: every one up to 2^53, and past it those
        // whose low bits are zero.
        long n when (double)n is var d && d < 9.2233720368547758E18 && (long)d == n => d,
        ulong n when (double)n is var d && d < 1.8446744073709552E19 && (ulong)d == n => d,
        long or ulong => throw new ArrowValueException(field.Name, field.DataType, nameof(OverflowException)),
        _ => Refuse<double>(field, value)
    };

    // The nearest float; a finite double past a float's range is refused rather than written as infinity.
    private static float ToFloat(Field field, double value)
    {
        var narrowed = (float)value;
        if (float.IsInfinity(narrowed) && double.IsFinite(value))
            throw new ArrowValueException(field.Name, field.DataType, nameof(OverflowException));
        return narrowed;
    }

    private static TimeSpan TimeOfDay(Field field, object value) => value switch
    {
        TimeOnly t => t.ToTimeSpan(),
        TimeSpan s when TemporalUnits.IsTimeOfDay(s) => s,
        TimeSpan => throw new ArrowValueException(field.Name, field.DataType, nameof(OverflowException)),
        _ => Refuse<TimeSpan>(field, value)
    };

    private static Int128? SignedInt128(object value) => value switch
    {
        Int128 n => n,
        long n => n,
        int n => n,
        short n => n,
        sbyte n => n,
        ulong n => n,
        uint n => n,
        ushort n => n,
        byte n => n,
        _ => null
    };

    private static UInt128? UnsignedInt128(object value) => value switch
    {
        UInt128 n => n,
        ulong n => n,
        uint n => n,
        ushort n => n,
        byte n => n,
        _ => null
    };

    /// <summary>Refuses a value of a type the column does not take, naming the column and the value's type, never the value.</summary>
    private static T Refuse<T>(Field field, object value)
        => throw new ArrowValueException(field.Name, field.DataType, value.GetType().Name);
}
