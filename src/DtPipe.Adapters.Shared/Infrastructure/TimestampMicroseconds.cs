using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Shared.Infrastructure;

/// <summary>
/// The refusal of a nanosecond timestamp a column counting in microseconds would cut: a writer whose timestamp column stops
/// at the microsecond asks <see cref="Require"/> of each batch's timestamp array, and a value whose digits below it would be
/// dropped ends the run, naming the column. The question is <see cref="TemporalUnits.Holds"/>, the one the engine's guard asks
/// of a created column; a count with nothing below the microsecond passes, whatever its unit.
/// </summary>
public static class TimestampMicroseconds
{
    /// <summary>
    /// Refuses a value of <paramref name="moments"/> whose digits below the microsecond the column would drop, never the
    /// value itself. Any other unit holds in microseconds, and a null cell holds nothing.
    /// </summary>
    /// <param name="wayOut">What the person can do instead, worded to the writer's own columns.</param>
    /// <exception cref="ColumnValueRefusedException">A count is not a whole number of microseconds.</exception>
    public static void Require(TimestampArray moments, string column, string wayOut)
    {
        var type = (TimestampType)moments.Data.DataType;
        if (type.Unit != TimeUnit.Nanosecond) return;

        for (var row = 0; row < moments.Length; row++)
        {
            if (moments.GetValue(row) is { } count && !TemporalUnits.Holds(count, type.Unit, TimeUnit.Microsecond))
                throw new ColumnValueRefusedException(
                    "A record", column, ArrowTypeMap.Spell(type), "holds nanoseconds below the microsecond, which the column does not keep", wayOut);
        }
    }
}
