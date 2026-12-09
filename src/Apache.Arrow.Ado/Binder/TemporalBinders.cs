using System;
using System.Data.Common;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Apache.Arrow.Ado.Binder;

/// <summary>Date32 (days since epoch) Arrow → DbParameter binder.</summary>
public sealed class Date32Binder : BaseArrowBinder<Date32Array>
{
    public Date32Binder() : base(Date32Type.Default, (int)System.Data.DbType.Date) { }
    protected override void BindValue(Date32Array a, int row, DbParameter p)
        => p.Value = a.GetDateTime(row);
}

/// <summary>Date64 (ms since epoch) Arrow → DbParameter binder.</summary>
public sealed class Date64Binder : BaseArrowBinder<Date64Array>
{
    public Date64Binder() : base(Date64Type.Default, (int)System.Data.DbType.DateTime) { }
    protected override void BindValue(Date64Array a, int row, DbParameter p)
        => p.Value = a.GetDateTime(row);
}

/// <summary>
/// Timestamp Arrow → DbParameter binder, in the unit and zone of its column. A cell binds as the canonical reading
/// reads it: a zone-less column holds a wall clock, bound as a <see cref="DateTime"/> of no kind
/// (<see cref="Apache.Arrow.Serialization.Mapping.TemporalNormalization"/>), typed <see cref="System.Data.DbType.DateTime2"/>;
/// a zoned one an instant, bound as a <see cref="DateTimeOffset"/> in UTC, typed <see cref="System.Data.DbType.DateTimeOffset"/>.
/// </summary>
public sealed class TimestampBinder : BaseArrowBinder<TimestampArray>
{
    private readonly CanonicalCell _cell = new();

    /// <summary>The binder of a column of <see cref="TimestampType.Default"/>.</summary>
    public TimestampBinder() : this(TimestampType.Default) { }

    /// <summary>The binder of a column of <paramref name="type"/>.</summary>
    public TimestampBinder(TimestampType type)
        : base(type, string.IsNullOrEmpty(type.Timezone) ? (int)System.Data.DbType.DateTime2 : (int)System.Data.DbType.DateTimeOffset) { }

    protected override void BindValue(TimestampArray a, int row, DbParameter p)
        => p.Value = _cell.Read(a, row, p);

    public override void Dispose() => _cell.Release();
}

/// <summary>
/// Duration Arrow → DbParameter binder, in the unit of its column. A cell binds as the span it measures, a
/// <see cref="TimeSpan"/> as the canonical reading reads it, typed <see cref="System.Data.DbType.Time"/>.
/// </summary>
public sealed class DurationBinder : BaseArrowBinder<DurationArray>
{
    private readonly CanonicalCell _cell = new();

    /// <summary>The binder of a column of <see cref="DurationType.Millisecond"/>.</summary>
    public DurationBinder() : this(DurationType.Millisecond) { }

    /// <summary>The binder of a column of <paramref name="type"/>.</summary>
    public DurationBinder(DurationType type) : base(type, (int)System.Data.DbType.Time) { }

    protected override void BindValue(DurationArray a, int row, DbParameter p)
        => p.Value = _cell.Read(a, row, p);

    public override void Dispose() => _cell.Release();
}

/// <summary>
/// Decimal128 Arrow → DbParameter binder. A cell binds as the canonical reading reads it: a value no
/// <see cref="decimal"/> holds without loss is refused naming the parameter, never rounded.
/// </summary>
public sealed class Decimal128Binder : BaseArrowBinder<Decimal128Array>
{
    private readonly CanonicalCell _cell = new();

    public Decimal128Binder(Decimal128Type type) : base(type, (int)System.Data.DbType.Decimal) { }

    protected override void BindValue(Decimal128Array a, int row, DbParameter p)
        => p.Value = _cell.Read(a, row, p);

    public override void Dispose() => _cell.Release();
}

/// <summary>Decimal256 Arrow → DbParameter binder: what <see cref="Decimal128Binder"/> binds and refuses.</summary>
public sealed class Decimal256Binder : BaseArrowBinder<Decimal256Array>
{
    private readonly CanonicalCell _cell = new();

    public Decimal256Binder(Decimal256Type type) : base(type, (int)System.Data.DbType.Decimal) { }

    protected override void BindValue(Decimal256Array a, int row, DbParameter p)
        => p.Value = _cell.Read(a, row, p);

    public override void Dispose() => _cell.Release();
}
