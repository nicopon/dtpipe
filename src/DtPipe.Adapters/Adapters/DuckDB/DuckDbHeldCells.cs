using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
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
    /// Whether a column of <paramref name="type"/> can go as it is: <see cref="HeldCells.Require"/> tells the cells DuckDB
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

    /// <summary>
    /// What DuckDB judges of a run of cells besides what <see cref="HeldCells.Require"/> does: a date or a timestamp past
    /// the range it has a date for, and a text that is not UTF-8. A null cell holds nothing, whatever its buffer says.
    /// </summary>
    /// <exception cref="ArrowValueException">It names <paramref name="column"/>, never the value.</exception>
    public static void Leaf(IArrowArray cells, int start, int count, string column)
    {
        switch (cells)
        {
            case Date32Array days:
                if (HeldCells.FirstOutside(days, start, count, -InfiniteDays, InfiniteDays) is not null) throw PastTheRange(days, column);
                break;
            case TimestampArray moments:
                RequireMoments(moments, start, count, column);
                break;
            case StringArray texts:
                HeldCells.RequireUtf8(texts, start, count, column);
                break;
        }
    }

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
        if (HeldCells.FirstOutside(moments, 0, moments.Length, first, last) is not null) throw PastTheRange(moments, column);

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

    private static void RequireMoments(TimestampArray moments, int start, int count, string column)
    {
        var (first, last) = MomentsOf(((TimestampType)moments.Data.DataType).Unit);
        var end = start + count;
        while (HeldCells.FirstOutside(moments, start, end - start, first, last) is { } outside)
        {
            if (moments.Values[outside] is not Infinite and not -Infinite) throw PastTheRange(moments, column);
            start = outside + 1;
        }
    }

    private static ArrowValueException PastTheRange(IArrowArray cells, string column)
        => new(column, cells.Data.DataType, nameof(OverflowException));

    // The first and last counts of a timestamp that are dates to DuckDB, in its own unit.
    private static (long First, long Last) MomentsOf(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => (FirstMicrosecond / 1_000_000, (Infinite - 1) / 1_000_000),
        TimeUnit.Millisecond => (FirstMicrosecond / 1_000, (Infinite - 1) / 1_000),
        TimeUnit.Microsecond => (FirstMicrosecond, Infinite - 1),
        _ => (FirstNanosecond, Infinite - 1)
    };
}
