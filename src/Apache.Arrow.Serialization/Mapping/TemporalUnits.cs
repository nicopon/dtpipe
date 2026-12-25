using System;
using Apache.Arrow.Types;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>
/// The one conversion from a <see cref="TimeSpan"/> to the unit an Arrow duration or time of day declares:
/// what lies below the unit is dropped toward zero, and a negative value stays negative. The ADO consumers
/// and <see cref="ArrowAppender"/> both count through it, so a driver's value and a value a step hands on
/// land on the same number. <see cref="ReadTimeOfDay(Time32Array, int, string)"/> is the one reading of a
/// stored time of day.
/// </summary>
public static class TemporalUnits
{
    /// <summary>
    /// The value counted in <paramref name="unit"/>. A count the unit cannot hold throws <see cref="OverflowException"/>,
    /// which the caller refuses by its column: nanoseconds overflow past about 292 years, where an unchecked product
    /// would wrap unseen.
    /// </summary>
    public static long FromTicks(TimeSpan value, TimeUnit unit) => unit switch
    {
        TimeUnit.Second => value.Ticks / TimeSpan.TicksPerSecond,
        TimeUnit.Millisecond => value.Ticks / TimeSpan.TicksPerMillisecond,
        TimeUnit.Microsecond => value.Ticks / TimeSpan.TicksPerMicrosecond,
        TimeUnit.Nanosecond => checked(value.Ticks * TimeSpan.NanosecondsPerTick),
        _ => throw new NotSupportedException($"No conversion to the time unit {unit}."),
    };

    /// <summary>Whether <paramref name="ticks"/> is a whole number of <paramref name="unit"/>, which <see cref="FromTicks"/> then cuts nothing of.</summary>
    public static bool IsWhole(long ticks, TimeUnit unit) => unit switch
    {
        TimeUnit.Second => ticks % TimeSpan.TicksPerSecond == 0,
        TimeUnit.Millisecond => ticks % TimeSpan.TicksPerMillisecond == 0,
        TimeUnit.Microsecond => ticks % TimeSpan.TicksPerMicrosecond == 0,
        _ => true,
    };

    /// <summary>
    /// Whether a column counting in <paramref name="column"/> keeps exactly the moment counted <paramref name="stored"/>
    /// in <paramref name="unit"/>: a whole number of the column's unit, within the range it counts. A zone changes no
    /// count, so it has no part here.
    /// </summary>
    public static bool Holds(long stored, TimeUnit unit, TimeUnit column)
    {
        var (from, to) = (PerSecond(unit), PerSecond(column));
        if (from == to) return true;
        if (from > to) return stored % (from / to) == 0;

        var factor = to / from;
        return stored >= long.MinValue / factor && stored <= long.MaxValue / factor;
    }

    private static long PerSecond(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => 1,
        TimeUnit.Millisecond => 1_000,
        TimeUnit.Microsecond => 1_000_000,
        TimeUnit.Nanosecond => 1_000_000_000,
        _ => throw new NotSupportedException($"No count in the time unit {unit}."),
    };

    /// <summary>Whether <paramref name="value"/> is a time of day: from midnight, under 24 hours.</summary>
    public static bool IsTimeOfDay(TimeSpan value) => value >= TimeSpan.Zero && value < TimeSpan.FromDays(1);

    /// <summary>
    /// Whether a count stored in <paramref name="unit"/> is a time of day: from 0 included to one day excluded,
    /// judged on the count itself. A <see cref="TimeOnly"/> read off it has already dropped what lies below
    /// 100 ns toward zero, which turns a count a hair under zero into midnight.
    /// </summary>
    public static bool IsTimeOfDay(long stored, TimeUnit unit) => (ulong)stored < (ulong)PerDay(unit);

    /// <summary>
    /// The time of day a time32 column stores at <paramref name="index"/>, null for a null cell. A count outside
    /// <see cref="IsTimeOfDay(long, TimeUnit)"/> is refused naming <paramref name="column"/>, never read as
    /// another time and never quoted. Every reading of a time of day goes through here.
    /// </summary>
    /// <exception cref="ArrowValueException">The cell is not a time of day.</exception>
    public static TimeOnly? ReadTimeOfDay(Time32Array array, int index, string column)
    {
        if (array.GetValue(index) is not { } stored) return null;
        Require(stored, ((Time32Type)array.Data.DataType).Unit, array.Data.DataType, column);
        return array.GetTime(index);
    }

    /// <summary>The time of day a time64 column stores at <paramref name="index"/>; see <see cref="ReadTimeOfDay(Time32Array, int, string)"/>.</summary>
    /// <exception cref="ArrowValueException">The cell is not a time of day.</exception>
    public static TimeOnly? ReadTimeOfDay(Time64Array array, int index, string column)
    {
        if (array.GetValue(index) is not { } stored) return null;
        Require(stored, ((Time64Type)array.Data.DataType).Unit, array.Data.DataType, column);
        return array.GetTime(index);
    }

    private static void Require(long stored, TimeUnit unit, IArrowType type, string column)
    {
        if (!IsTimeOfDay(stored, unit))
            throw new ArrowValueException(column, type, "not a time of day: from 0 up to one day, excluded");
    }

    private static long PerDay(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => TimeSpan.TicksPerDay / TimeSpan.TicksPerSecond,
        TimeUnit.Millisecond => TimeSpan.TicksPerDay / TimeSpan.TicksPerMillisecond,
        TimeUnit.Microsecond => TimeSpan.TicksPerDay / TimeSpan.TicksPerMicrosecond,
        TimeUnit.Nanosecond => TimeSpan.TicksPerDay * TimeSpan.NanosecondsPerTick,
        _ => throw new NotSupportedException($"No time of day in the time unit {unit}."),
    };
}
