using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using DeltaLake;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// The columns of a key, by their Delta types, and the reading of a key off a batch whose columns are the table's, in
/// its order. Its values go through <see cref="RowKeyReader"/>, each in its key form: an integer
/// as a <see cref="long"/>, a float as a <see cref="double"/>, a timestamp as ticks (an instant in UTC, a wall clock as
/// its digits), a binary as <see cref="RowKeyBytes"/>; a decimal, a text, a date and a boolean as they read.
/// </summary>
internal sealed class DeltaKeyColumns
{
    private readonly RowKeyReader _reader;

    public DeltaKeyColumns(DeltaStructType schema, IReadOnlyList<int> positions)
    {
        Fields = positions.Select(p => schema.Fields[p]).ToArray();
        _reader = new RowKeyReader(positions, (column, value) => Canonical(Fields[column].Type, value));
    }

    /// <summary>The key's columns, in the order <c>--key</c> names them.</summary>
    public IReadOnlyList<DeltaStructField> Fields { get; }

    public string Names => string.Join(", ", Fields.Select(f => $"'{f.Name}'"));

    /// <inheritdoc cref="RowKeyReader.Read"/>
    public (RowKey? Key, int NullColumn)[] Read(RecordBatch batch) => _reader.Read(batch);

    private static object Canonical(DeltaType type, object value) => (type, value) switch
    {
        (DeltaPrimitiveType { Name: "byte" or "short" or "integer" or "long" }, _) => Convert.ToInt64(value, CultureInfo.InvariantCulture),
        (DeltaPrimitiveType { Name: "float" or "double" }, _) => Convert.ToDouble(value, CultureInfo.InvariantCulture),
        (DeltaPrimitiveType { Name: "timestamp" }, DateTimeOffset instant) => instant.UtcTicks,
        // A wall clock read as an instant's digits: an INT96 file, or a source stored under --delta-wall-clock utc.
        (DeltaPrimitiveType { Name: "timestamp" or "timestamp_ntz" }, DateTime clock) => clock.Ticks,
        (DeltaPrimitiveType { Name: "timestamp_ntz" }, DateTimeOffset instant) => instant.DateTime.Ticks,
        (_, byte[] bytes) => new RowKeyBytes(bytes),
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
    private readonly HashSet<RowKey> _keys = [];
    private IComparable[]?[]? _sorted;

    public DeltaKeyColumns Columns { get; } = columns;

    public int Count => _keys.Count;

    /// <summary>Adds a key; false when the set holds it already.</summary>
    public bool Add(RowKey key)
    {
        _sorted = null;
        return _keys.Add(key);
    }

    public bool Contains(RowKey key) => _keys.Contains(key);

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
