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

    // The first instant DuckDB has a date for.
    private const long FirstMicrosecond = -9_223_372_022_400_000_000;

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
            or ArrowTypeId.Date32 or ArrowTypeId.Time32 or ArrowTypeId.Time64
            || type is TimestampType { Unit: TimeUnit.Microsecond }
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

    private static void RequireMoments(TimestampArray moments, int start, int count, string column)
    {
        var end = start + count;
        while (HeldCells.FirstOutside(moments, start, end - start, FirstMicrosecond, Infinite - 1) is { } outside)
        {
            if (moments.Values[outside] is not Infinite and not -Infinite) throw PastTheRange(moments, column);
            start = outside + 1;
        }
    }

    private static ArrowValueException PastTheRange(IArrowArray cells, string column)
        => new(column, cells.Data.DataType, nameof(OverflowException));
}
