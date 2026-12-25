using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Core.Infrastructure.Readers;

/// <summary>
/// The one Arrow form each type travels in, given where a reader hands its batches over, so that no step and no writer
/// meets a second encoding of a type. A value enters whole or its reading is refused; none is rounded.
/// </summary>
/// <remarks>
/// At every depth: a text or a binary under 32-bit offsets, a list under them whatever its layout, a date in days, a
/// timestamp, a time of day and a duration in microseconds, a decimal on 128 bits, a boolean as bits, a half float as a float, a 128-bit integer of
/// DuckDB as a <c>decimal(38, 0)</c>, and the values of a dictionary or of runs rather than their encoding. A decimal
/// wider than 38 digits takes the width of one that declares none (<see cref="DecimalWidth.Of(int?, int?)"/>). A type no
/// step reads (an interval, a union) is left as it is, for the gate of a writer to refuse by its name.
/// </remarks>
public sealed class CanonicalForm
{
    private const int LongestDecimal = 38;

    private readonly Schema _read;
    private long _rows;

    /// <param name="read">The schema of the batches as the source gives them.</param>
    public CanonicalForm(Schema read)
    {
        _read = read;
        Schema = Of(read);
    }

    /// <summary>The schema of what <see cref="Read"/> returns; the source's own when every column is in its form.</summary>
    public Schema Schema { get; }

    public static Schema Of(Schema schema)
    {
        var fields = schema.FieldsList.Select(Of).ToList();
        return fields.Zip(schema.FieldsList).All(pair => ReferenceEquals(pair.First, pair.Second)) ? schema : new Schema(fields, schema.Metadata);
    }

    /// <summary>The field of the column in its form, <paramref name="field"/> itself when it is already in it.</summary>
    public static Field Of(Field field)
    {
        var form = FormOf(field);
        return ReferenceEquals(form, field) || ArrowTake.CanTake(form.DataType) ? form : field;
    }

    /// <summary>
    /// <paramref name="batch"/> under <see cref="Schema"/>. It takes the batch: the result owns its buffers, those of a
    /// column already in its form included, and a refusal disposes it.
    /// </summary>
    /// <exception cref="ColumnValueRefusedException">A value has no exact place in the form of its column, which it names.</exception>
    public RecordBatch Read(RecordBatch batch)
    {
        var before = _rows;
        _rows += batch.Length;
        if (ReferenceEquals(Schema, _read)) return batch;

        using (batch)
        {
            var columns = new IArrowArray[batch.ColumnCount];
            var built = 0;
            try
            {
                for (; built < columns.Length; built++)
                {
                    var (from, to) = (_read.GetFieldByIndex(built), Schema.GetFieldByIndex(built));
                    columns[built] = ReferenceEquals(from, to)
                        ? ArrowOwnership.RetainArray(batch.Column(built))
                        : Converted(batch.Column(built), from, to, before);
                }
            }
            catch
            {
                for (var i = 0; i < built; i++) columns[i].Dispose();
                throw;
            }
            return new RecordBatch(Schema, columns, batch.Length);
        }
    }

    private static IArrowArray Converted(IArrowArray column, Field from, Field to, long before)
    {
        try
        {
            // The two conversions ordinary sources ask for, spared the positions the others go through.
            if (column is TimestampArray moments && moments.Data.DataType is TimestampType unit) return Microseconds(moments, unit, null, to.DataType);

            if (column is DictionaryArray dictionary) return OfDictionary(dictionary, null, from, to);

            var rows = new int[column.Length];
            for (var row = 0; row < rows.Length; row++) rows[row] = row;
            return Convert(column, rows, from, to);
        }
        catch (Unfit value)
        {
            throw new ColumnValueRefusedException(
                value.Row is { } row ? $"Record {before + row + 1}" : "A record", to.Name, ArrowTypeMap.Spell(from), value.Problem, value.Remedy);
        }
    }

    // ── The form of a field ──────────────────────────────────────────────

    private static Field FormOf(Field field)
    {
        if (ArrowTypeMap.IsBool8(field)) return Stored(field, BooleanType.Default);
        if (IsInt128(field, out _)) return Stored(field, new Decimal128Type(LongestDecimal, 0));

        switch (field.DataType)
        {
            // Before FixedSizeBinaryType, which every decimal type derives from.
            case Decimal32Type d: return With(field, new Decimal128Type(d.Precision, d.Scale));
            case Decimal64Type d: return With(field, new Decimal128Type(d.Precision, d.Scale));
            case Decimal256Type d: return ArrowTypeMap.GetField(field.Name, ArrowTypeMap.GetLogicalType(typeof(decimal), d.Precision, d.Scale), field.IsNullable);
            case DictionaryType d: return FormOf(With(field, d.ValueType));
            case RunEndEncodedType r: return FormOf(With(field, r.ValuesDataType));
            case LargeStringType or StringViewType: return With(field, StringType.Default);
            case LargeBinaryType or BinaryViewType: return With(field, BinaryType.Default);
            case Date64Type: return With(field, Date32Type.Default);
            case HalfFloatType: return With(field, FloatType.Default);
            case TimestampType { Unit: not TimeUnit.Microsecond } t: return With(field, new TimestampType(TimeUnit.Microsecond, t.Timezone));
            case Time32Type or Time64Type { Unit: TimeUnit.Nanosecond }: return With(field, new Time64Type(TimeUnit.Microsecond));
            case DurationType { Unit: not TimeUnit.Microsecond }: return With(field, DurationType.Microsecond);
            case MapType map:
                {
                    var (key, value) = (FormOf(map.KeyField), FormOf(map.ValueField));
                    return ReferenceEquals(key, map.KeyField) && ReferenceEquals(value, map.ValueField) ? field : With(field, new MapType(key, value, map.KeySorted));
                }
            case ListType list:
                {
                    var item = FormOf(list.ValueField);
                    return ReferenceEquals(item, list.ValueField) ? field : With(field, new ListType(item));
                }
            case LargeListType or ListViewType or LargeListViewType or FixedSizeListType:
                return With(field, new ListType(FormOf(((NestedType)field.DataType).Fields[0])));
            case StructType structure:
                {
                    var fields = structure.Fields.Select(FormOf).ToList();
                    return fields.Zip(structure.Fields).All(pair => ReferenceEquals(pair.First, pair.Second)) ? field : With(field, new StructType(fields));
                }
            default:
                return field;
        }
    }

    private static Field With(Field field, IArrowType type) => new(field.Name, type, field.IsNullable, field.HasMetadata ? field.Metadata : null);

    // The field of a type an extension stood for, which its own Arrow type now says.
    private static Field Stored(Field field, IArrowType type)
        => new(field.Name, type, field.IsNullable, field.Metadata.Where(kv => kv.Key is not (ArrowExtensionInfo.NameKey or ArrowExtensionInfo.MetadataKey)));

    private static bool IsInt128(Field field, out bool signed)
    {
        signed = false;
        if (!ArrowTypeMap.IsOpaque(field) || !ArrowExtensionInfo.TryRead(field, out var opaque)) return false;
        var type = ArrowOpaqueCodec.DecodedType(opaque.VendorName, opaque.TypeName);
        signed = type == typeof(Int128);
        return signed || type == typeof(UInt128);
    }

    // ── The cells under it ───────────────────────────────────────────────

    /// <summary>A value with no exact place in its column's form; <see cref="Row"/> is null below a list, whose rows are not the batch's.</summary>
    private sealed class Unfit(int? row, string problem, string remedy) : Exception(problem)
    {
        public int? Row { get; } = row;
        public string Problem { get; } = problem;
        public string Remedy { get; } = remedy;
    }

    /// <summary>The cells of <paramref name="source"/> at <paramref name="rows"/>, a negative row being a null, in the form <paramref name="to"/> names.</summary>
    private static IArrowArray Convert(IArrowArray source, int[] rows, Field from, Field to)
    {
        if (ReferenceEquals(from.DataType, to.DataType)) return ArrowTake.Take(source, rows);

        switch (source)
        {
            case DictionaryArray dictionary:
                return OfDictionary(dictionary, rows, from, to);
            case RunEndEncodedArray runs:
                return Convert(runs.Values, System.Array.ConvertAll(rows, row => row < 0 ? -1 : runs.FindPhysicalIndex(row)),
                    With(from, ((RunEndEncodedType)from.DataType).ValuesDataType), to);
        }

        // What a null row holds is nothing to read, nor to refuse, at any depth below it.
        rows = System.Array.ConvertAll(rows, row => row < 0 || source.IsNull(row) ? -1 : row);
        switch (source)
        {
            case TimestampArray moments:
                return Microseconds(moments, (TimestampType)from.DataType, rows, to.DataType);
            case Time32Array times:
                return Fixed<long>(rows, to.DataType, (k, row) => Microseconds(times.Values[row], ((Time32Type)from.DataType).Unit, k, "a time of day"));
            case Time64Array times:
                return Fixed<long>(rows, to.DataType, (k, row) => Microseconds(times.Values[row], ((Time64Type)from.DataType).Unit, k, "a time of day"));
            case DurationArray spans:
                return Fixed<long>(rows, to.DataType, (k, row) => Microseconds(spans.Values[row], ((DurationType)from.DataType).Unit, k, "a duration"));
            case Date64Array days:
                return Fixed<int>(rows, to.DataType, (k, row) => Days(days.Values[row], k));
            case HalfFloatArray halves:
                return Fixed<float>(rows, to.DataType, (_, row) => (float)halves.Values[row]);
            case Int8Array truths:
                {
                    var bits = new BooleanArray.Builder().Reserve(rows.Length);
                    foreach (var row in rows)
                        if (row < 0) bits.AppendNull();
                        else bits.Append(truths.Values[row] != 0);
                    return bits.Build();
                }
            // Before FixedSizeBinaryArray, which every decimal array derives from.
            case Decimal32Array or Decimal64Array or Decimal256Array:
                return Decimals((FixedSizeBinaryArray)source, rows, ScaleOf(from.DataType), to, cell => new BigInteger(cell));
            case FixedSizeBinaryArray integers when IsInt128(from, out var signed):
                return Decimals(integers, rows, 0, to, cell => new BigInteger(cell, isUnsigned: !signed));
            case StringViewArray or BinaryViewArray:
                {
                    var views = (BinaryViewArray)source;
                    return Bytes(rows, to.DataType, row => views.GetBytes(row));
                }
            case LargeStringArray or LargeBinaryArray:
                {
                    var large = (LargeBinaryArray)source;
                    return Bytes(rows, to.DataType, row => large.GetBytes(row));
                }
            case StructArray structure:
                return Struct(structure, rows, (StructType)from.DataType, to);
            // A map before the list it is laid out as.
            case MapArray map:
                return List(map.Data.Children[0], rows, row => (map.ValueOffsets[row], map.GetValueLength(row)), Entries((MapType)from.DataType), Entries((MapType)to.DataType), to.DataType);
            case ListArray list:
                return ListOf(list, rows, row => (list.ValueOffsets[row], list.GetValueLength(row)), from, to);
            case LargeListArray list:
                return ListOf(list, rows, row => ((int)list.ValueOffsets[row], list.GetValueLength(row)), from, to);
            case ListViewArray list:
                return ListOf(list, rows, row => (list.ValueOffsets[row], list.Sizes[row]), from, to);
            case LargeListViewArray list:
                return ListOf(list, rows, row => ((int)list.ValueOffsets[row], (int)list.Sizes[row]), from, to);
            case FixedSizeListArray list:
                {
                    var size = ((FixedSizeListType)from.DataType).ListSize;
                    return ListOf(list, rows, row => ((list.Offset + row) * size, size), from, to);
                }
            default:
                throw new NotSupportedException($"Column '{from.Name}' is {ArrowTypeMap.Spell(from)}, which has no reading as {ArrowTypeMap.Spell(to)}.");
        }
    }

    /// <summary>The values <paramref name="dictionary"/> stands for; <paramref name="rows"/> null takes them all.</summary>
    private static IArrowArray OfDictionary(DictionaryArray dictionary, int[]? rows, Field from, Field to)
    {
        var positions = dictionary.Indices switch
        {
            Int8Array a => Positions(a, rows),
            UInt8Array a => Positions(a, rows),
            Int16Array a => Positions(a, rows),
            UInt16Array a => Positions(a, rows),
            Int32Array a => Positions(a, rows),
            UInt32Array a => Positions(a, rows),
            Int64Array a => Positions(a, rows),
            UInt64Array a => Positions(a, rows),
            var other => throw new NotSupportedException($"A dictionary indexed by {ArrowTypeMap.Spell(other.Data.DataType)} cannot be decoded."),
        };
        return Convert(dictionary.Dictionary, positions, With(from, ((DictionaryType)from.DataType).ValueType), to);
    }

    // Each row's position in the dictionary, and -1 for a null row.
    private static int[] Positions<T>(PrimitiveArray<T> indices, int[]? rows) where T : struct, IBinaryInteger<T>
    {
        var values = indices.Values;
        var positions = new int[rows?.Length ?? indices.Length];
        for (var k = 0; k < positions.Length; k++)
        {
            var row = rows is null ? k : rows[k];
            positions[k] = row < 0 || indices.IsNull(row) ? -1 : int.CreateChecked(values[row]);
        }
        return positions;
    }

    /// <summary>The moments counted in microseconds; <paramref name="rows"/> null takes them all.</summary>
    private static IArrowArray Microseconds(TimestampArray moments, TimestampType unit, int[]? rows, IArrowType to)
    {
        var from = moments.Values;
        var counts = new ArrowBuffer.Builder<long>(rows?.Length ?? from.Length);
        counts.Resize(rows?.Length ?? from.Length);
        var micros = counts.Span;
        var ticks = unit.Unit switch { TimeUnit.Second => 1_000_000L, TimeUnit.Millisecond => 1_000L, _ => 1L };
        for (var k = 0; k < micros.Length; k++)
        {
            var row = rows is null ? k : rows[k];
            if (row < 0 || (rows is null && moments.IsNull(k))) continue;
            var count = from[row];
            if (unit.Unit == TimeUnit.Nanosecond)
            {
                micros[k] = count / 1_000;
                if (micros[k] * 1_000 != count)
                    throw FinerThanMicrosecond(k, "a timestamp");
            }
            else
            {
                micros[k] = unchecked(count * ticks);
                if (micros[k] / ticks != count)
                    throw new Unfit(k, "holds a moment further than a timestamp counts in microseconds", "Correct it in the source's query, or where the data is written.");
            }
        }
        return Built(to, micros.Length, rows is null ? row => moments.IsValid(row) : row => rows[row] >= 0, rows is null && moments.NullCount == 0, counts.Build());
    }

    private static long Microseconds(long count, TimeUnit unit, int row, string what)
    {
        if (unit == TimeUnit.Nanosecond)
            return count % 1_000 == 0 ? count / 1_000 : throw FinerThanMicrosecond(row, what);

        var factor = unit switch { TimeUnit.Second => 1_000_000L, TimeUnit.Millisecond => 1_000L, _ => 1L };
        var micros = unchecked(count * factor);
        return micros / factor == count ? micros : throw PastMicroseconds(row, what);
    }

    private static Unfit PastMicroseconds(int row, string what)
        => new(row, $"holds more than {what} counts in microseconds", "Correct it in the source's query, or where the data is written.");

    private static Unfit FinerThanMicrosecond(int row, string what)
        => new(row, $"holds nanoseconds below the microsecond, which {what} is read at",
            "Truncate it to the microsecond in the source's query, or where the data is written.");

    private static int Days(long milliseconds, int row)
    {
        const long day = 24 * 60 * 60 * 1000;
        var days = Math.DivRem(milliseconds, day, out var rest);
        return rest == 0 && days is >= int.MinValue and <= int.MaxValue
            ? (int)days
            : throw new Unfit(row, "holds a time of day under a type of whole days", "Write the column as a timestamp, or truncate it to the day where it is written.");
    }

    private delegate BigInteger Unscaled(ReadOnlySpan<byte> cell);

    private static IArrowArray Decimals(FixedSizeBinaryArray source, int[] rows, int scale, Field to, Unscaled read)
    {
        var target = (Decimal128Type)to.DataType;
        var shift = BigInteger.Pow(10, Math.Abs(target.Scale - scale));
        var limit = BigInteger.Pow(10, target.Precision);
        return Fixed<Int128>(rows, target, (k, row) =>
        {
            var value = read(source.GetBytes(row));
            if (target.Scale >= scale) value *= shift;
            else
            {
                value = BigInteger.DivRem(value, shift, out var rest);
                if (!rest.IsZero)
                    throw new Unfit(k, $"holds more than the {target.Scale} decimals it is read at", "Round it, or cast it to a text or a double, in the source's query.");
            }
            return BigInteger.Abs(value) < limit
                ? (Int128)value
                : throw new Unfit(k, $"holds more digits than {ArrowTypeMap.Spell(target)} keeps", "Cast it to a text or a double in the source's query.");
        });
    }

    private static int ScaleOf(IArrowType type) => type switch
    {
        Decimal32Type d => d.Scale,
        Decimal64Type d => d.Scale,
        _ => ((Decimal256Type)type).Scale,
    };

    private static IArrowArray Fixed<T>(int[] rows, IArrowType to, Func<int, int, T> read) where T : unmanaged
    {
        var values = new ArrowBuffer.Builder<T>(rows.Length);
        values.Resize(rows.Length);
        var cells = values.Span;
        for (var k = 0; k < rows.Length; k++)
            cells[k] = rows[k] < 0 ? default : read(k, rows[k]);
        return Built(to, rows.Length, row => rows[row] >= 0, false, values.Build());
    }

    private delegate ReadOnlySpan<byte> Cell(int row);

    private static IArrowArray Bytes(int[] rows, IArrowType to, Cell read)
    {
        var offsets = Offsets(rows, row => read(row).Length);
        var bytes = new ArrowBuffer.Builder<byte>(offsets[^1]);
        bytes.Resize(offsets[^1]);
        for (var k = 0; k < rows.Length; k++)
            if (rows[k] >= 0) read(rows[k]).CopyTo(bytes.Span[offsets[k]..]);
        return Built(to, rows.Length, row => rows[row] >= 0, false, new ArrowBuffer.Builder<int>(offsets.Length).Append(offsets).Build(), bytes.Build());
    }

    private static int[] Offsets(int[] rows, Func<int, int> length)
    {
        var offsets = new int[rows.Length + 1];
        for (var k = 0; k < rows.Length; k++)
        {
            var next = (long)offsets[k] + (rows[k] < 0 ? 0 : length(rows[k]));
            offsets[k + 1] = next <= int.MaxValue
                ? (int)next
                : throw new Unfit(null, "holds more in one batch than 32-bit offsets reach", "Write the source in smaller batches.");
        }
        return offsets;
    }

    private static IArrowArray Struct(StructArray structure, int[] rows, StructType from, Field to)
    {
        // A struct's offset applies to its children, which are not sliced with it.
        var under = System.Array.ConvertAll(rows, row => row < 0 ? -1 : structure.Offset + row);
        var type = (StructType)to.DataType;
        var children = new ArrayData[type.Fields.Count];
        for (var i = 0; i < children.Length; i++)
            children[i] = Convert(ArrowArrayFactory.BuildArray(structure.Data.Children[i]), under, from.Fields[i], type.Fields[i]).Data;
        return Nested(type, rows, [], children);
    }

    private static IArrowArray ListOf(IArrowArray list, int[] rows, Func<int, (int Start, int Length)> range, Field from, Field to)
        => List(list.Data.Children[0], rows, range, ((NestedType)from.DataType).Fields[0], ((ListType)to.DataType).ValueField, to.DataType);

    private static IArrowArray List(ArrayData items, int[] rows, Func<int, (int Start, int Length)> range, Field from, Field to, IArrowType type)
    {
        var offsets = Offsets(rows, row => range(row).Length);
        var under = new int[offsets[^1]];
        for (var k = 0; k < rows.Length; k++)
        {
            if (rows[k] < 0) continue;
            var (start, length) = range(rows[k]);
            for (var i = 0; i < length; i++) under[offsets[k] + i] = start + i;
        }

        IArrowArray children;
        try { children = Convert(ArrowArrayFactory.BuildArray(items), under, from, to); }
        catch (Unfit value) { throw new Unfit(null, value.Problem, value.Remedy); }
        return Nested(type, rows, [new ArrowBuffer.Builder<int>(offsets.Length).Append(offsets).Build()], [children.Data]);
    }

    private static Field Entries(MapType map) => new("entries", map.KeyValueType, false);

    private static IArrowArray Nested(IArrowType type, int[] rows, ArrowBuffer[] buffers, ArrayData[] children)
    {
        var validity = Validity(rows.Length, row => rows[row] >= 0, out var nulls);
        return ArrowArrayFactory.BuildArray(new ArrayData(type, rows.Length, nulls, 0, [validity, .. buffers], children));
    }

    private static IArrowArray Built(IArrowType type, int length, Func<int, bool> valid, bool allValid, params ArrowBuffer[] buffers)
    {
        var nulls = 0;
        var validity = allValid ? ArrowBuffer.Empty : Validity(length, valid, out nulls);
        return ArrowArrayFactory.BuildArray(new ArrayData(type, length, nulls, 0, [validity, .. buffers]));
    }

    private static ArrowBuffer Validity(int length, Func<int, bool> valid, out int nulls)
    {
        nulls = 0;
        var bits = new ArrowBuffer.BitmapBuilder(length);
        for (var row = 0; row < length; row++)
        {
            var held = valid(row);
            if (!held) nulls++;
            bits.Append(held);
        }
        if (nulls > 0) return bits.Build();
        bits.Build().Dispose();
        return ArrowBuffer.Empty;
    }
}
