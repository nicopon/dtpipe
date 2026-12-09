using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DeltaLake;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// The key of one row: the values of its key columns, each in the one form its Delta type has here, so that a row of
/// the source and a row read back from a data file compare equal when they hold the same values. Two keys are equal
/// when their values are, a binary by its bytes; a float by <see cref="double.Equals(double)"/>, as Spark's MERGE
/// compares (a NaN equals a NaN, and 0.0 equals -0.0).
/// </summary>
internal readonly struct DeltaKey : IEquatable<DeltaKey>
{
    private readonly object? _one;
    private readonly object[]? _many;
    private readonly int _hash;

    private DeltaKey(object? one, object[]? many, int hash) => (_one, _many, _hash) = (one, many, hash);

    public static DeltaKey Of(object value) => new(value, null, value.GetHashCode());

    public static DeltaKey Of(object[] values)
    {
        var hash = new HashCode();
        foreach (var value in values) hash.Add(value);
        return new DeltaKey(null, values, hash.ToHashCode());
    }

    /// <summary>The value of the key's <paramref name="column"/>-th column.</summary>
    public object this[int column] => _many?[column] ?? _one!;

    public bool Equals(DeltaKey other)
    {
        if (_hash != other._hash) return false;
        if (_many is null) return Equals(_one, other._one);
        if (other._many is null || other._many.Length != _many.Length) return false;
        for (var i = 0; i < _many.Length; i++)
            if (!Equals(_many[i], other._many[i])) return false;
        return true;
    }

    public override bool Equals(object? obj) => obj is DeltaKey other && Equals(other);

    public override int GetHashCode() => _hash;
}

/// <summary>A binary key value, equal to another of the same bytes.</summary>
internal sealed class DeltaKeyBytes(byte[] bytes) : IEquatable<DeltaKeyBytes>
{
    public byte[] Bytes { get; } = bytes;

    public bool Equals(DeltaKeyBytes? other) => other is not null && Bytes.AsSpan().SequenceEqual(other.Bytes);

    public override bool Equals(object? obj) => Equals(obj as DeltaKeyBytes);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(Bytes);
        return hash.ToHashCode();
    }
}

/// <summary>
/// The columns of a key, by their Delta types, and the reading of a key off a batch whose columns are the table's, in
/// its order. A value is read through <see cref="ArrowTypeMap.CompileValueReader"/> and put in its key form: an integer
/// as a <see cref="long"/>, a float as a <see cref="double"/>, a timestamp as ticks (an instant in UTC, a wall clock as
/// its digits), a binary as <see cref="DeltaKeyBytes"/>; a decimal, a text, a date and a boolean as they read.
/// </summary>
internal sealed class DeltaKeyColumns
{
    private readonly int[] _positions;

    public DeltaKeyColumns(DeltaStructType schema, IReadOnlyList<int> positions)
    {
        _positions = positions.ToArray();
        Fields = _positions.Select(p => schema.Fields[p]).ToArray();
    }

    /// <summary>The key's columns, in the order <c>--key</c> names them.</summary>
    public IReadOnlyList<DeltaStructField> Fields { get; }

    public string Names => string.Join(", ", Fields.Select(f => $"'{f.Name}'"));

    /// <summary>
    /// The key of each row of <paramref name="batch"/>, or null for a row whose key holds a null; and, for such a row,
    /// the first key column that is null.
    /// </summary>
    public (DeltaKey? Key, int NullColumn)[] Read(RecordBatch batch)
    {
        var readers = new Func<int, object?>[_positions.Length];
        for (var k = 0; k < _positions.Length; k++)
        {
            var position = _positions[k];
            readers[k] = ArrowTypeMap.CompileValueReader(batch.Column(position), batch.Schema.GetFieldByIndex(position));
        }

        var keys = new (DeltaKey?, int)[batch.Length];
        for (var row = 0; row < batch.Length; row++)
        {
            if (_positions.Length == 1)
            {
                keys[row] = readers[0](row) is { } value ? (DeltaKey.Of(Canonical(Fields[0].Type, value)), -1) : (null, 0);
                continue;
            }

            var values = new object[_positions.Length];
            var nullColumn = -1;
            for (var k = 0; k < values.Length && nullColumn < 0; k++)
            {
                if (readers[k](row) is { } value) values[k] = Canonical(Fields[k].Type, value);
                else nullColumn = k;
            }
            keys[row] = nullColumn < 0 ? (DeltaKey.Of(values), -1) : (null, nullColumn);
        }
        return keys;
    }

    /// <summary>The memory a key of these values is counted at: the set's entry, and each value with its content.</summary>
    public static long Footprint(DeltaKey key, int columns)
    {
        long bytes = 64;
        for (var k = 0; k < columns; k++)
        {
            bytes += 24 + key[k] switch
            {
                string text => 2L * text.Length,
                DeltaKeyBytes binary => binary.Bytes.Length,
                _ => 0
            };
        }
        return bytes;
    }

    private static object Canonical(DeltaType type, object value) => (type, value) switch
    {
        (DeltaPrimitiveType { Name: "byte" or "short" or "integer" or "long" }, _) => Convert.ToInt64(value, CultureInfo.InvariantCulture),
        (DeltaPrimitiveType { Name: "float" or "double" }, _) => Convert.ToDouble(value, CultureInfo.InvariantCulture),
        (DeltaPrimitiveType { Name: "timestamp" }, DateTimeOffset instant) => instant.UtcTicks,
        // A wall clock read as an instant's digits: an INT96 file, or a source stored under --delta-wall-clock utc.
        (DeltaPrimitiveType { Name: "timestamp" or "timestamp_ntz" }, DateTime clock) => clock.Ticks,
        (DeltaPrimitiveType { Name: "timestamp_ntz" }, DateTimeOffset instant) => instant.DateTime.Ticks,
        (_, byte[] bytes) => new DeltaKeyBytes(bytes),
        _ => value
    };
}

/// <summary>
/// A set of keys, and which data files may hold one of them, judged by the bounds each file's statistics give its key
/// columns.
/// </summary>
/// <remarks>
/// A file may hold a key unless, for some key column whose values are ordered and whose bounds the file gives, no key of
/// the set lies between them. Only an integer, a decimal, a date and a timestamp are judged; a text, a binary, a boolean
/// and a float never rule a file out, nor does a bound absent or unread. A timestamp's greatest bound is widened by a
/// millisecond, the precision engines round it to, so a file is never skipped for a bound rounded down.
/// </remarks>
internal sealed class DeltaKeySet(DeltaKeyColumns columns)
{
    private readonly HashSet<DeltaKey> _keys = [];
    private IComparable[]?[]? _sorted;

    public DeltaKeyColumns Columns { get; } = columns;

    public int Count => _keys.Count;

    /// <summary>Adds a key; false when the set holds it already.</summary>
    public bool Add(DeltaKey key)
    {
        _sorted = null;
        return _keys.Add(key);
    }

    public bool Contains(DeltaKey key) => _keys.Contains(key);

    /// <summary>False only when the statistics of <paramref name="file"/> show it holds no key of the set.</summary>
    public bool MayHold(DeltaAddFile file)
    {
        if (_keys.Count == 0) return false;
        if (file.Stats is null) return true;

        try
        {
            _sorted ??= Columns.Fields.Select((field, k) => Ordered(field.Type)
                ? _keys.Select(key => (IComparable)key[k]).Order().ToArray()
                : null).ToArray();

            using var stats = JsonDocument.Parse(file.Stats);
            if (!stats.RootElement.TryGetProperty("minValues", out var least) || !stats.RootElement.TryGetProperty("maxValues", out var greatest))
                return true;

            for (var k = 0; k < Columns.Fields.Count; k++)
            {
                if (_sorted[k] is not { } values) continue;
                var field = Columns.Fields[k];
                if (Bound(field.Type, least, field.Name, greatest: false) is not { } min
                    || Bound(field.Type, greatest, field.Name, greatest: true) is not { } max)
                    continue;
                if (!AnyBetween(values, min, max)) return false;
            }
            return true;
        }
        // A bound that does not read as the key's values do rules nothing out.
        catch (Exception ex) when (ex is JsonException or FormatException or InvalidOperationException or OverflowException or ArgumentException)
        {
            return true;
        }
    }

    private static bool AnyBetween(IComparable[] values, IComparable min, IComparable max)
    {
        int low = 0, high = values.Length;
        while (low < high)
        {
            var middle = (low + high) / 2;
            if (values[middle].CompareTo(min) < 0) low = middle + 1;
            else high = middle;
        }
        return low < values.Length && values[low].CompareTo(max) <= 0;
    }

    private static bool Ordered(DeltaType type)
        => type is DeltaDecimalType or DeltaPrimitiveType { Name: "byte" or "short" or "integer" or "long" or "date" or "timestamp" or "timestamp_ntz" };

    /// <summary>A key column's bound in a file's statistics, in the key's form; null when the file gives none.</summary>
    private static IComparable? Bound(DeltaType type, JsonElement bounds, string column, bool greatest)
    {
        if (!bounds.TryGetProperty(column, out var bound)) return null;
        return type switch
        {
            DeltaDecimalType => bound.ValueKind == JsonValueKind.Number ? bound.GetDecimal() : null,
            DeltaPrimitiveType { Name: "date" } => DateOnly.ParseExact(bound.GetString()!, "yyyy-MM-dd", CultureInfo.InvariantCulture),
            DeltaPrimitiveType { Name: "timestamp" or "timestamp_ntz" } p => Widened(Instant(bound.GetString()!, p.Name == "timestamp"), greatest),
            _ => bound.ValueKind == JsonValueKind.Number ? bound.GetInt64() : null
        };
    }

    private static long Instant(string text, bool utc)
    {
        var at = DateTimeOffset.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal);
        return utc ? at.UtcTicks : at.DateTime.Ticks;
    }

    private static long Widened(long ticks, bool greatest) => greatest ? ticks + TimeSpan.TicksPerMillisecond : ticks;
}
