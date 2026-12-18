using System.Buffers.Binary;
using System.Text.Unicode;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;

namespace DtPipe.Adapters.Common;

/// <summary>
/// What the cells of a column must hold for the format that takes them as they are, which reads a buffer and judges
/// nothing: a count outside a day for a time of day, a decimal past its precision and a text that is not UTF-8 are
/// stored as given, to read later as another value. One walk covers a list, a fixed-size list, a struct and a map
/// without descending under a null parent, whose children hold nothing to read; what only one format judges (a date
/// range, a timestamp bound) is handed to <see cref="Leaf"/>.
/// </summary>
internal static class HeldCells
{
    /// <summary>A run of cells of one array a format judges for itself; it throws <see cref="ArrowValueException"/> naming <paramref name="column"/>.</summary>
    internal delegate void Leaf(IArrowArray cells, int start, int count, string column);

    /// <summary>
    /// Whether <see cref="Require"/> has anything to judge in a column of <paramref name="type"/> without a <see cref="Leaf"/>:
    /// a time of day or a decimal, at any depth. A column that does not need no pass.
    /// </summary>
    public static bool Judges(IArrowType type) => type switch
    {
        Time32Type or Time64Type or Decimal32Type or Decimal64Type or Decimal128Type => true,
        MapType map => Judges(map.KeyField.DataType) || Judges(map.ValueField.DataType),
        ListType list => Judges(list.ValueDataType),
        FixedSizeListType list => Judges(list.ValueDataType),
        StructType structure => structure.Fields.Any(field => Judges(field.DataType)),
        _ => false
    };

    /// <summary>Refuses a cell its type does not hold; a null cell holds nothing, whatever its buffer says.</summary>
    /// <param name="cells">The column's cells.</param>
    /// <param name="column">The column's name, as a refusal names it.</param>
    /// <param name="also">What a format judges besides, at every leaf of the walk.</param>
    /// <param name="requireMapKeys">True when a map's keys cannot be null (Parquet requires every map key).</param>
    /// <exception cref="ArrowValueException">It names <paramref name="column"/>, never the value.</exception>
    public static void Require(IArrowArray cells, string column, Leaf? also = null, bool requireMapKeys = false)
        => RequireRun(cells, 0, cells.Length, column, also, requireMapKeys);

    /// <summary>The position of the first cell that is not null and lies outside the two bounds, null when there is none.</summary>
    internal static int? FirstOutside<T>(PrimitiveArray<T> cells, int start, int count, T first, T last)
        where T : struct, IEquatable<T>, IComparable<T>
    {
        var values = cells.Values.Slice(start, count);
        for (var from = 0; from < count; from++)
        {
            var found = values[from..].IndexOfAnyExceptInRange(first, last);
            if (found < 0) return null;
            from += found;
            if (cells.IsValid(start + from)) return start + from;
        }
        return null;
    }

    /// <exception cref="ArrowValueException">A text is not UTF-8. It names <paramref name="column"/>, never the value.</exception>
    public static void RequireUtf8(StringArray texts, int start, int count, string column)
    {
        var offsets = texts.ValueOffsets.Slice(start, count + 1);
        if (System.Text.Ascii.IsValid(texts.ValueBuffer.Span[offsets[0]..offsets[^1]])) return;

        for (var i = start; i < start + count; i++)
            if (texts.IsValid(i) && !Utf8.IsValid(texts.GetBytes(i)))
                throw new ArrowValueException(column, texts.Data.DataType, "not valid UTF-8");
    }

    private static void RequireRun(IArrowArray cells, int start, int count, string column, Leaf? also, bool requireMapKeys)
    {
        if (count == 0) return;

        switch (cells)
        {
            // The one reading of a time of day words its refusal.
            case Time32Array times:
                if (FirstOutside(times, start, count, 0, (int)LastOfDay(((Time32Type)times.Data.DataType).Unit)) is { } time)
                    TemporalUnits.ReadTimeOfDay(times, time, column);
                break;
            case Time64Array times:
                if (FirstOutside(times, start, count, 0, LastOfDay(((Time64Type)times.Data.DataType).Unit)) is { } longTime)
                    TemporalUnits.ReadTimeOfDay(times, longTime, column);
                break;
            case FixedSizeBinaryArray numbers when PrecisionOf(numbers.Data.DataType) is { } precision:
                RequireDigits(numbers, start, count, precision, column);
                break;
            // Before ListArray: a map derives from it, and its ListArray.Values holds the entries struct.
            case MapArray map:
                if (requireMapKeys && map.Keys.NullCount > 0)
                    RequireNonNullKeys(map, start, count, column);
                RequireElements(map, ((ListArray)map).Values, i => map.ValueOffsets[i], start, count, column, also, requireMapKeys);
                break;
            case ListArray lists:
                RequireElements(lists, lists.Values, i => lists.ValueOffsets[i], start, count, column, also, requireMapKeys);
                break;
            case FixedSizeListArray lists:
                var size = ((FixedSizeListType)lists.Data.DataType).ListSize;
                RequireElements(lists, lists.Values, i => (lists.Offset + i) * size, start, count, column, also, requireMapKeys);
                break;
            // A struct's children are already cut to the struct's own rows.
            case StructArray structure:
                foreach (var field in structure.Fields)
                    RequireElements(structure, field, i => i, start, count, column, also, requireMapKeys);
                break;
            default:
                also?.Invoke(cells, start, count, column);
                break;
        }
    }

    private static void RequireNonNullKeys(MapArray map, int start, int count, string column)
    {
        var keys = map.Keys;
        var offsets = map.ValueOffsets;
        var end = start + count;
        for (var row = start; row < end; row++)
        {
            if (map.IsNull(row)) continue;
            for (var i = offsets[row]; i < offsets[row + 1]; i++)
                if (keys.IsNull(i)) throw new ArrowValueException(column, map.Data.DataType, "a null key");
        }
    }

    // All the elements of a run of parents at once when none is null; else those of each run of non-null parents,
    // since none reads what lies under a null one.
    private static void RequireElements(
        IArrowArray parents, IArrowArray elements, Func<int, int> firstOf, int start, int count, string column, Leaf? also, bool requireMapKeys)
    {
        var end = start + count;
        if (parents.NullCount == 0)
        {
            RequireRun(elements, firstOf(start), firstOf(end) - firstOf(start), column, also, requireMapKeys);
            return;
        }

        for (var i = start; i < end; i++)
        {
            if (parents.IsNull(i)) continue;
            var last = i;
            while (last + 1 < end && parents.IsValid(last + 1)) last++;
            RequireRun(elements, firstOf(i), firstOf(last + 1) - firstOf(i), column, also, requireMapKeys);
            i = last;
        }
    }

    private static void RequireDigits(FixedSizeBinaryArray numbers, int start, int count, int precision, string column)
    {
        var width = ((FixedSizeBinaryType)numbers.Data.DataType).ByteWidth;
        var bytes = numbers.ValueBuffer.Span.Slice((numbers.Offset + start) * width, count * width);
        var limit = Int128.One;
        for (var i = 0; i < precision; i++) limit *= 10;

        for (var i = 0; i < count; i++)
        {
            var cell = bytes.Slice(i * width, width);
            var number = width switch
            {
                4 => BinaryPrimitives.ReadInt32LittleEndian(cell),
                8 => BinaryPrimitives.ReadInt64LittleEndian(cell),
                _ => BinaryPrimitives.ReadInt128LittleEndian(cell)
            };
            if ((number >= limit || number <= -limit) && numbers.IsValid(start + i))
                throw new ArrowValueException(column, numbers.Data.DataType, nameof(OverflowException));
        }
    }

    private static int? PrecisionOf(IArrowType type) => type switch
    {
        Decimal32Type d => d.Precision,
        Decimal64Type d => d.Precision,
        Decimal128Type d => d.Precision,
        _ => null
    };

    private static long LastOfDay(TimeUnit unit) => TemporalUnits.FromTicks(TimeSpan.FromDays(1), unit) - 1;
}
