using System;
using Apache.Arrow.Types;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>
/// The one conversion from a <see cref="TimeSpan"/> to the unit an Arrow duration or time of day declares:
/// what lies below the unit is dropped toward zero, and a negative value stays negative. The ADO consumers
/// and <see cref="ArrowAppender"/> both count through it, so a driver's value and a value a step hands on
/// land on the same number.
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

    /// <summary>Whether <paramref name="value"/> is a time of day: from midnight, under 24 hours.</summary>
    public static bool IsTimeOfDay(TimeSpan value) => value >= TimeSpan.Zero && value < TimeSpan.FromDays(1);
}
