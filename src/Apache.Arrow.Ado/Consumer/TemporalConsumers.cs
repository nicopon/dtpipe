using System;
using System.IO;
using System.Data.Common;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Apache.Arrow.Ado.Consumer;

/// <summary>The accessor a temporal consumer reads its column with.</summary>
internal enum TemporalRead : byte
{
    Unresolved,
    DateTime,
    DateTimeOffset,
    TimeSpan,
    /// <summary>
    /// <see cref="DbDataReader.GetValue"/>, whose result the consumer inspects cell by cell: a value of a type it
    /// does not take is refused by its column, never written as a null, which would lose the cell and report success.
    /// </summary>
    Boxed,
}

/// <summary>
/// Resolves once, at a column's first value, the accessor its consumer reads it with, from the type the
/// driver declares for the column: a temporal type through its typed accessor, which hands the value over
/// unboxed; any other through <see cref="DbDataReader.GetValue"/>, which the consumer inspects cell by cell.
/// A driver whose field type follows the current cell rather than the column (SQLite reports each value's
/// storage class) never declares a temporal type, so it stays on <see cref="DbDataReader.GetValue"/>.
/// </summary>
internal static class TemporalReads
{
    public static TemporalRead Resolve(ref TemporalRead read, DbDataReader reader, int ordinal)
    {
        if (read != TemporalRead.Unresolved) return read;

        var type = reader.GetFieldType(ordinal);
        read = type == typeof(DateTime) ? TemporalRead.DateTime
            : type == typeof(DateTimeOffset) ? TemporalRead.DateTimeOffset
            : type == typeof(TimeSpan) ? TemporalRead.TimeSpan
            : TemporalRead.Boxed;
        return read;
    }

    /// <summary>The cell as a <see cref="TimeSpan"/>, through the accessor resolved for its column.</summary>
    public static TimeSpan ReadTimeSpan(ref TemporalRead read, DbDataReader reader, int ordinal, string readAs)
    {
        if (Resolve(ref read, reader, ordinal) == TemporalRead.TimeSpan)
            return reader.GetFieldValue<TimeSpan>(ordinal);

        var value = reader.GetValue(ordinal);
        return value is TimeSpan span ? span : throw CannotRead(value, readAs);
    }

    /// <summary>The fault of a value of another type: it names the type, never the value.</summary>
    public static InvalidCastException CannotRead(object value, string readAs)
        => new($"A {value.GetType().Name} cannot be read as {readAs}.");
}

/// <summary>
/// The ticks of a <see cref="TimeSpan"/> as a count of an Arrow time unit, truncated toward zero as Arrow's own
/// conversion truncates them. A count the unit cannot hold throws <see cref="OverflowException"/>, which refuses
/// the cell by its column: nanoseconds overflow past about 292 years, and Arrow's conversion wraps them unseen.
/// </summary>
internal static class TemporalUnits
{
    public static long FromTicks(long ticks, TimeUnit unit) => unit switch
    {
        TimeUnit.Second => ticks / TimeSpan.TicksPerSecond,
        TimeUnit.Millisecond => ticks / TimeSpan.TicksPerMillisecond,
        TimeUnit.Microsecond => ticks / TimeSpan.TicksPerMicrosecond,
        TimeUnit.Nanosecond => checked(ticks * TimeSpan.NanosecondsPerTick),
        _ => throw new NotSupportedException($"No conversion to the time unit {unit}."),
    };
}

public sealed class Date32Consumer : BaseAdoConsumer<Date32Array.Builder, Date32Array, Date32Type>
{
    public Date32Consumer(int columnIndex) : base(columnIndex, Date32Type.Default, new Date32Array.Builder()) { }
    protected override void ConsumeValue(DbDataReader reader)
    {
        Builder.Append(reader.GetDateTime(ColumnIndex));
    }
}

public sealed class Date64Consumer : BaseAdoConsumer<Date64Array.Builder, Date64Array, Date64Type>
{
    public Date64Consumer(int columnIndex) : base(columnIndex, Date64Type.Default, new Date64Array.Builder()) { }
    protected override void ConsumeValue(DbDataReader reader)
    {
        Builder.Append(reader.GetDateTime(ColumnIndex));
    }
}

public sealed class TimestampConsumer : BaseAdoConsumer<TimestampArray.Builder, TimestampArray, TimestampType>
{
    private TemporalRead _read;

    public TimestampConsumer(int columnIndex, TimestampType type)
        : base(columnIndex, type, new TimestampArray.Builder(type)) { }
    protected override void ConsumeValue(DbDataReader reader)
    {
        switch (TemporalReads.Resolve(ref _read, reader, ColumnIndex))
        {
            case TemporalRead.DateTime:
                Builder.Append(Apache.Arrow.Serialization.Mapping.TemporalNormalization.ToOffset(reader.GetDateTime(ColumnIndex)));
                return;
            case TemporalRead.DateTimeOffset:
                Builder.Append(reader.GetFieldValue<DateTimeOffset>(ColumnIndex));
                return;
        }

        var obj = reader.GetValue(ColumnIndex);
        if (obj is DateTimeOffset dto)
            Builder.Append(dto);
        else if (obj is DateTime dt)
            // Not new DateTimeOffset(dt): it resolves a zone-less value against the local zone.
            Builder.Append(Apache.Arrow.Serialization.Mapping.TemporalNormalization.ToOffset(dt));
        else
            throw TemporalReads.CannotRead(obj, "a timestamp");
    }
}

/// <summary>
/// An elapsed time in the unit its column declares. A value finer than the unit is truncated toward zero, as
/// a timestamp's is; a value the unit cannot hold is refused by its column.
/// </summary>
public sealed class DurationConsumer : BaseAdoConsumer<DurationArray.Builder, DurationArray, DurationType>
{
    private TemporalRead _read;

    public DurationConsumer(int columnIndex, DurationType type)
        : base(columnIndex, type, new DurationArray.Builder(type)) { }
    protected override void ConsumeValue(DbDataReader reader)
    {
        var value = TemporalReads.ReadTimeSpan(ref _read, reader, ColumnIndex, "a duration");
        Builder.Append(TemporalUnits.FromTicks(value.Ticks, ArrowTypeInstance.Unit));
    }
}

/// <summary>A time of day in seconds or milliseconds since midnight, as its column declares; what it refuses is <see cref="Time64Consumer"/>'s.</summary>
public sealed class Time32Consumer : BaseAdoConsumer<Time32Array.Builder, Time32Array, Time32Type>
{
    private TemporalRead _read;

    public Time32Consumer(int columnIndex, Time32Type type)
        : base(columnIndex, type, new Time32Array.Builder(type))
    {
        if (type.Unit is not (TimeUnit.Second or TimeUnit.Millisecond))
            throw new ArgumentException($"A 32-bit time of day counts seconds or milliseconds, not {type.Unit}.", nameof(type));
    }
    protected override void ConsumeValue(DbDataReader reader)
    {
        var value = TemporalReads.ReadTimeSpan(ref _read, reader, ColumnIndex, "a time of day");
        Builder.Append(checked((int)Time64Consumer.SinceMidnight(value, ArrowTypeInstance.Unit, reader, ColumnIndex)));
    }
}

/// <summary>
/// A time of day in microseconds or nanoseconds since midnight, as its column declares. The driver's
/// <see cref="TimeSpan"/> is a clock reading only inside [0, 24h): a value outside it (MySQL <c>TIME</c> reaches
/// 838 hours and may be negative) is an elapsed time, not a time of day, and is refused by column name rather
/// than written as a wrong hour.
/// </summary>
public sealed class Time64Consumer : BaseAdoConsumer<Time64Array.Builder, Time64Array, Time64Type>
{
    private TemporalRead _read;

    public Time64Consumer(int columnIndex, Time64Type type)
        : base(columnIndex, type, new Time64Array.Builder(type))
    {
        if (type.Unit is not (TimeUnit.Microsecond or TimeUnit.Nanosecond))
            throw new ArgumentException($"A 64-bit time of day counts microseconds or nanoseconds, not {type.Unit}.", nameof(type));
    }
    protected override void ConsumeValue(DbDataReader reader)
    {
        var value = TemporalReads.ReadTimeSpan(ref _read, reader, ColumnIndex, "a time of day");
        Builder.Append(SinceMidnight(value, ArrowTypeInstance.Unit, reader, ColumnIndex));
    }

    /// <summary>Microseconds since midnight; a value outside one day is refused naming <paramref name="columnName"/>.</summary>
    public static long ToMicroseconds(TimeSpan value, string columnName)
        => IsTimeOfDay(value) ? value.Ticks / TimeSpan.TicksPerMicrosecond : throw NotATimeOfDay(value, columnName);

    /// <summary>A count of <paramref name="unit"/> since midnight; the column is named only to refuse a value outside one day.</summary>
    internal static long SinceMidnight(TimeSpan value, TimeUnit unit, DbDataReader reader, int ordinal)
        => IsTimeOfDay(value) ? TemporalUnits.FromTicks(value.Ticks, unit) : throw NotATimeOfDay(value, reader.GetName(ordinal));

    private static bool IsTimeOfDay(TimeSpan value) => value >= TimeSpan.Zero && value < TimeSpan.FromDays(1);

    private static InvalidDataException NotATimeOfDay(TimeSpan value, string columnName)
        => new($"Column '{columnName}' holds {value}, which is not a time of day (0 to 24 hours). " +
               "Cast the column to text in the query to read it.");
}

public sealed class Decimal128Consumer : BaseAdoConsumer<Decimal128Array.Builder, Decimal128Array, Decimal128Type>
{
    private readonly int _scale;
    public Decimal128Consumer(int columnIndex, Decimal128Type type) : base(columnIndex, type, new Decimal128Array.Builder(type)) => _scale = type.Scale;
    protected override void ConsumeValue(DbDataReader reader)
    {
        Builder.Append(Apache.Arrow.Serialization.Mapping.DecimalWidth.ForBuilder(reader.GetDecimal(ColumnIndex), _scale));
    }
}

public sealed class Decimal256Consumer : BaseAdoConsumer<Decimal256Array.Builder, Decimal256Array, Decimal256Type>
{
    private readonly int _scale;
    public Decimal256Consumer(int columnIndex, Decimal256Type type) : base(columnIndex, type, new Decimal256Array.Builder(type)) => _scale = type.Scale;
    protected override void ConsumeValue(DbDataReader reader)
    {
        Builder.Append(Apache.Arrow.Serialization.Mapping.DecimalWidth.ForBuilder(reader.GetDecimal(ColumnIndex), _scale));
    }
}
