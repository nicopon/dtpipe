using System.Buffers;
using System.Globalization;
using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DeltaLake;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// The statistics of one data file, gathered batch by batch, which a reader skips the file by: its row count, and
/// for each top-level column of a scalar type its count of nulls; for a number, a date or a timestamp, its least and
/// greatest values too. A list has none, and a text no bounds.
/// </summary>
/// <remarks>
/// A bound is written only when it is exact or wider than the values: a reader that trusts it skips no row it should
/// read. A floating column that holds a NaN or an infinity has no bounds, which JSON cannot spell or which order
/// nothing. A timestamp bound is written to the millisecond, as Spark writes it: the least value rounded down, the
/// greatest rounded up. A <c>timestamp</c> is spelled in UTC with a <c>Z</c>, a <c>timestamp_ntz</c> without one.
/// </remarks>
internal sealed class DeltaFileStats
{
    private readonly DeltaStructField[] _columns;
    private readonly long[] _nulls;
    private readonly IColumnBounds?[] _bounds;

    public DeltaFileStats(DeltaStructType schema)
    {
        _columns = schema.Fields.ToArray();
        _nulls = new long[_columns.Length];
        _bounds = _columns.Select(c => Bounds(c.Type)).ToArray();
    }

    public long Records { get; private set; }

    /// <summary>Adds a batch whose columns are the table's, in its order.</summary>
    public void Add(RecordBatch batch)
    {
        Records += batch.Length;
        for (var i = 0; i < _columns.Length; i++)
        {
            if (_columns[i].Type is DeltaArrayType) continue;
            var array = batch.Column(i);
            _nulls[i] += array.NullCount;
            _bounds[i]?.Add(array, batch.Schema.GetFieldByIndex(i));
        }
    }

    public string ToJson()
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer, DeltaLogJson.WriterOptions))
        {
            writer.WriteStartObject();
            writer.WriteNumber("numRecords", Records);
            WriteBounds(writer, "minValues", least: true);
            WriteBounds(writer, "maxValues", least: false);
            writer.WriteStartObject("nullCount");
            for (var i = 0; i < _columns.Length; i++)
            {
                if (_columns[i].Type is not DeltaArrayType)
                    writer.WriteNumber(_columns[i].Name, _nulls[i]);
            }
            writer.WriteEndObject();
            writer.WriteEndObject();
        }
        return System.Text.Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private void WriteBounds(Utf8JsonWriter writer, string name, bool least)
    {
        writer.WriteStartObject(name);
        for (var i = 0; i < _columns.Length; i++)
            _bounds[i]?.Write(writer, _columns[i].Name, least);
        writer.WriteEndObject();
    }

    private static IColumnBounds? Bounds(DeltaType type) => type switch
    {
        DeltaPrimitiveType { Name: "byte" or "short" or "integer" or "long" } => new IntegerBounds(),
        DeltaPrimitiveType { Name: "float" or "double" } => new FloatingBounds(),
        DeltaDecimalType => new DecimalBounds(),
        DeltaPrimitiveType { Name: "date" } => new DateBounds(),
        DeltaPrimitiveType { Name: "timestamp" } => new TimestampBounds(utc: true),
        DeltaPrimitiveType { Name: "timestamp_ntz" } => new TimestampBounds(utc: false),
        _ => null
    };

    private interface IColumnBounds
    {
        void Add(IArrowArray array, Field field);

        /// <summary>Writes the bound under <paramref name="name"/>, or nothing when the column holds no value it bounds.</summary>
        void Write(Utf8JsonWriter writer, string name, bool least);
    }

    /// <summary>The least and the greatest of the values added; null before the first.</summary>
    private struct Extent<T> where T : struct, IComparisonOperators<T, T, bool>
    {
        private T? _min, _max;

        public void Add(T value) => Add(value, value);

        public void Add(T least, T greatest)
        {
            if (_min is not { } min || least < min) _min = least;
            if (_max is not { } max || greatest > max) _max = greatest;
        }

        public readonly T? Of(bool least) => least ? _min : _max;
    }

    private sealed class IntegerBounds : IColumnBounds
    {
        private Extent<long> _seen;

        public void Add(IArrowArray array, Field field)
        {
            for (var i = 0; i < array.Length; i++)
            {
                long? value = array switch
                {
                    Int8Array a => a.GetValue(i),
                    Int16Array a => a.GetValue(i),
                    Int32Array a => a.GetValue(i),
                    Int64Array a => a.GetValue(i),
                    _ => throw new InvalidOperationException($"Column '{field.Name}' is not an integer column.")
                };
                if (value is { } v) _seen.Add(v);
            }
        }

        public void Write(Utf8JsonWriter writer, string name, bool least)
        {
            if (_seen.Of(least) is { } value) writer.WriteNumber(name, value);
        }
    }

    private sealed class FloatingBounds : IColumnBounds
    {
        private Extent<double> _seen;
        private bool _unordered;

        public void Add(IArrowArray array, Field field)
        {
            for (var i = 0; i < array.Length && !_unordered; i++)
            {
                double? value = array switch
                {
                    FloatArray a => a.GetValue(i),
                    DoubleArray a => a.GetValue(i),
                    _ => throw new InvalidOperationException($"Column '{field.Name}' is not a floating column.")
                };
                if (value is not { } v) continue;
                if (!double.IsFinite(v)) { _unordered = true; break; }
                _seen.Add(v);
            }
        }

        public void Write(Utf8JsonWriter writer, string name, bool least)
        {
            if (!_unordered && _seen.Of(least) is { } value) writer.WriteNumber(name, value);
        }
    }

    private sealed class DecimalBounds : IColumnBounds
    {
        private Extent<decimal> _seen;

        public void Add(IArrowArray array, Field field)
        {
            var read = ArrowTypeMap.CompileValueReader(array, field);
            for (var i = 0; i < array.Length; i++)
            {
                if (read(i) is decimal v) _seen.Add(v);
            }
        }

        public void Write(Utf8JsonWriter writer, string name, bool least)
        {
            if (_seen.Of(least) is { } value) writer.WriteNumber(name, value);
        }
    }

    private sealed class DateBounds : IColumnBounds
    {
        private Extent<int> _seen;

        public void Add(IArrowArray array, Field field)
        {
            if (array is not Date32Array dates)
                throw new InvalidOperationException($"Column '{field.Name}' is not a date column.");
            for (var i = 0; i < dates.Length; i++)
            {
                if (dates.GetValue(i) is { } v) _seen.Add(v);
            }
        }

        public void Write(Utf8JsonWriter writer, string name, bool least)
        {
            if (_seen.Of(least) is { } days)
                writer.WriteString(name, DateOnly.FromDayNumber(DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber + days)
                    .ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));
        }
    }

    private sealed class TimestampBounds(bool utc) : IColumnBounds
    {
        private const long MicrosPerMilli = 1000;
        private Extent<long> _seen;

        public void Add(IArrowArray array, Field field)
        {
            if (array is not TimestampArray timestamps || field.DataType is not TimestampType type)
                throw new InvalidOperationException($"Column '{field.Name}' is not a timestamp column.");
            // A batch in nanoseconds reaches a column of microseconds only with whole microseconds (TargetColumnGuard);
            // a bound is kept outward all the same, the least toward the past and the greatest toward the future.
            for (var i = 0; i < timestamps.Length; i++)
            {
                if (timestamps.GetValue(i) is not { } raw) continue;
                var (least, greatest) = type.Unit switch
                {
                    TimeUnit.Second => (raw * 1_000_000L, raw * 1_000_000L),
                    TimeUnit.Millisecond => (raw * 1_000L, raw * 1_000L),
                    TimeUnit.Microsecond => (raw, raw),
                    _ => MicrosAround(raw)
                };
                _seen.Add(least, greatest);
            }
        }

        // The microseconds at or before a count of nanoseconds, and those at or after it.
        private static (long Least, long Greatest) MicrosAround(long nanos)
        {
            var (micros, rest) = long.DivRem(nanos, 1_000L);
            return (rest < 0 ? micros - 1 : micros, rest > 0 ? micros + 1 : micros);
        }

        public void Write(Utf8JsonWriter writer, string name, bool least)
        {
            if (_seen.Of(least) is not { } micros) return;
            var (millis, rest) = long.DivRem(micros, MicrosPerMilli);
            if (least && rest < 0) millis--;
            if (!least && rest > 0) millis++;
            var at = DateTime.UnixEpoch.AddTicks(millis * TimeSpan.TicksPerMillisecond);
            writer.WriteString(name, at.ToString(utc ? "yyyy-MM-dd'T'HH:mm:ss.fff'Z'" : "yyyy-MM-dd'T'HH:mm:ss.fff", CultureInfo.InvariantCulture));
        }
    }
}
