using System.Buffers.Binary;
using System.Text;
using System.Text.Unicode;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// What the cells of a column handed to DuckDB as it is must hold. DuckDB takes the buffers without judging
/// them: a count outside its type's range, a decimal past its precision or a text that is not UTF-8 is stored
/// as given, to read as another value or to fail a later query.
/// </summary>
internal static class DuckDbHeldCells
{
    // DuckDB reads the greatest count of a date or a timestamp, and its opposite, as its two infinities.
    private const int InfiniteDays = int.MaxValue;
    private const long Infinite = long.MaxValue;

    // The first instants DuckDB has a date for: its first day, and the first whole day nanoseconds count.
    private const long FirstMicrosecond = -9_223_372_022_400_000_000;
    private const long FirstNanosecond = -9_223_286_400_000_000_000;

    /// <summary>
    /// Whether a column of <paramref name="type"/> can go as it is: <see cref="Require"/> tells the cells DuckDB
    /// does not hold from those it does, where the type has some. A type not named here is rebuilt instead.
    /// </summary>
    public static bool Covers(IArrowType type) => type switch
    {
        // A map derives from a list, and is not one.
        MapType => false,
        ListType list => Covers(list.ValueDataType),
        FixedSizeListType list => Covers(list.ValueDataType),
        _ => type.TypeId is ArrowTypeId.Null or ArrowTypeId.Boolean
            or ArrowTypeId.Int8 or ArrowTypeId.Int16 or ArrowTypeId.Int32 or ArrowTypeId.Int64
            or ArrowTypeId.UInt8 or ArrowTypeId.UInt16 or ArrowTypeId.UInt32 or ArrowTypeId.UInt64
            or ArrowTypeId.Float or ArrowTypeId.Double
            or ArrowTypeId.Decimal32 or ArrowTypeId.Decimal64 or ArrowTypeId.Decimal128
            or ArrowTypeId.String or ArrowTypeId.Binary or ArrowTypeId.FixedSizedBinary
            or ArrowTypeId.Date32 or ArrowTypeId.Time32 or ArrowTypeId.Time64 or ArrowTypeId.Timestamp
    };

    /// <summary>Refuses a cell DuckDB's type does not hold; a null cell holds nothing, whatever its buffer says.</summary>
    /// <exception cref="ArrowValueException">It names <paramref name="column"/>, never the value.</exception>
    public static void Require(IArrowArray cells, string column) => RequireRun(cells, 0, cells.Length, column);

    /// <summary>
    /// <paramref name="moments"/> counted in microseconds, as a TIMESTAMP and a TIMESTAMPTZ are. A nanosecond count with
    /// digits below the microsecond is refused, so the division drops nothing. No cast of DuckDB's does it: it reads the greatest count of a unit as an infinity,
    /// where nanoseconds end on a date of 2262.
    /// </summary>
    /// <exception cref="ArrowValueException">DuckDB has no such date. It names <paramref name="column"/>, never the value.</exception>
    /// <exception cref="ColumnValueRefusedException">A nanosecond count has digits below the microsecond. It names <paramref name="column"/>, never the value.</exception>
    public static IArrowArray InMicroseconds(TimestampArray moments, string column)
    {
        var type = (TimestampType)moments.Data.DataType;
        TimestampMicroseconds.Require(moments, column,
            "Truncate it to the microsecond in the source query or a SQL step (CAST(… AS TIMESTAMP)), write it as text (--format), or write to an existing table whose column holds nanoseconds.");
        var (first, last) = type.Unit == TimeUnit.Nanosecond ? (long.MinValue, long.MaxValue) : MomentsOf(type.Unit);
        if (FirstOutside(moments, 0, moments.Length, first, last) is not null) throw PastTheRange(moments, column);

        var counts = new Int64Array.Builder().Reserve(moments.Length);
        for (var row = 0; row < moments.Length; row++)
        {
            if (moments.GetValue(row) is not { } count) counts.AppendNull();
            else counts.Append(type.Unit switch
            {
                TimeUnit.Second => count * 1_000_000,
                TimeUnit.Millisecond => count * 1_000,
                TimeUnit.Microsecond => count,
                _ => count / 1_000
            });
        }

        var counted = counts.Build().Data;
        return new TimestampArray(new ArrayData(new TimestampType(TimeUnit.Microsecond, type.Timezone), counted.Length, counted.NullCount, counted.Offset, counted.Buffers));
    }

    private static void RequireRun(IArrowArray cells, int start, int count, string column)
    {
        if (count == 0) return;

        switch (cells)
        {
            case Date32Array days:
                if (FirstOutside(days, start, count, -InfiniteDays, InfiniteDays) is not null) throw PastTheRange(days, column);
                break;
            case TimestampArray moments:
                RequireMoments(moments, start, count, column);
                break;
            // The one reading of a time of day words its refusal.
            case Time32Array times:
                if (FirstOutside(times, start, count, 0, (int)LastOfDay(((Time32Type)times.Data.DataType).Unit)) is { } time)
                    TemporalUnits.ReadTimeOfDay(times, time, column);
                break;
            case Time64Array times:
                if (FirstOutside(times, start, count, 0, LastOfDay(((Time64Type)times.Data.DataType).Unit)) is { } longTime)
                    TemporalUnits.ReadTimeOfDay(times, longTime, column);
                break;
            case StringArray texts:
                RequireUtf8(texts, start, count, column);
                break;
            case FixedSizeBinaryArray numbers when PrecisionOf(numbers.Data.DataType) is { } precision:
                RequireDigits(numbers, start, count, precision, column);
                break;
            case ListArray lists:
                RequireElements(lists, lists.Values, i => lists.ValueOffsets[i], start, count, column);
                break;
            case FixedSizeListArray lists:
                var size = ((FixedSizeListType)lists.Data.DataType).ListSize;
                RequireElements(lists, lists.Values, i => (lists.Offset + i) * size, start, count, column);
                break;
        }
    }

    // All the elements at once when no list is null; else each list's own, since none reads those under a null.
    private static void RequireElements(IArrowArray lists, IArrowArray elements, Func<int, int> firstOf, int start, int count, string column)
    {
        if (lists.NullCount == 0)
        {
            RequireRun(elements, firstOf(start), firstOf(start + count) - firstOf(start), column);
            return;
        }

        for (var i = start; i < start + count; i++)
            if (lists.IsValid(i))
                RequireRun(elements, firstOf(i), firstOf(i + 1) - firstOf(i), column);
    }

    private static void RequireMoments(TimestampArray moments, int start, int count, string column)
    {
        var (first, last) = MomentsOf(((TimestampType)moments.Data.DataType).Unit);
        var end = start + count;
        while (FirstOutside(moments, start, end - start, first, last) is { } outside)
        {
            if (moments.Values[outside] is not Infinite and not -Infinite) throw PastTheRange(moments, column);
            start = outside + 1;
        }
    }

    /// <summary>The position of the first cell that is not null and lies outside the two bounds, null when there is none.</summary>
    private static int? FirstOutside<T>(PrimitiveArray<T> cells, int start, int count, T first, T last)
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
            if ((number >= limit || number <= -limit) && numbers.IsValid(start + i)) throw PastTheRange(numbers, column);
        }
    }

    private static void RequireUtf8(StringArray texts, int start, int count, string column)
    {
        var offsets = texts.ValueOffsets.Slice(start, count + 1);
        if (Ascii.IsValid(texts.ValueBuffer.Span[offsets[0]..offsets[^1]])) return;

        for (var i = start; i < start + count; i++)
            if (texts.IsValid(i) && !Utf8.IsValid(texts.GetBytes(i)))
                throw new ArrowValueException(column, texts.Data.DataType, "not valid UTF-8");
    }

    private static ArrowValueException PastTheRange(IArrowArray cells, string column)
        => new(column, cells.Data.DataType, nameof(OverflowException));

    private static int? PrecisionOf(IArrowType type) => type switch
    {
        Decimal32Type d => d.Precision,
        Decimal64Type d => d.Precision,
        Decimal128Type d => d.Precision,
        _ => null
    };

    private static long LastOfDay(TimeUnit unit) => TemporalUnits.FromTicks(TimeSpan.FromDays(1), unit) - 1;

    // The first and last counts of a timestamp that are dates to DuckDB, in its own unit.
    private static (long First, long Last) MomentsOf(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => (FirstMicrosecond / 1_000_000, (Infinite - 1) / 1_000_000),
        TimeUnit.Millisecond => (FirstMicrosecond / 1_000, (Infinite - 1) / 1_000),
        TimeUnit.Microsecond => (FirstMicrosecond, Infinite - 1),
        _ => (FirstNanosecond, Infinite - 1)
    };
}
