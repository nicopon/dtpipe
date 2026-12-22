using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The key of one row: the values of its key columns, each in one form per column type, so that two rows
/// compare equal when they hold the same values, whatever batch or file each was read from. Two keys are equal
/// when their values are, a binary by its bytes; a float by <see cref="double.Equals(double)"/>, as Spark's MERGE
/// compares (a NaN equals a NaN, and 0.0 equals -0.0).
/// </summary>
internal readonly struct RowKey : IEquatable<RowKey>
{
    private readonly object? _one;
    private readonly object[]? _many;
    private readonly int _hash;

    private RowKey(object? one, object[]? many, int hash) => (_one, _many, _hash) = (one, many, hash);

    public static RowKey Of(object value) => new(value, null, value.GetHashCode());

    public static RowKey Of(object[] values)
    {
        var hash = new HashCode();
        foreach (var value in values) hash.Add(value);
        return new RowKey(null, values, hash.ToHashCode());
    }

    /// <summary>The value of the key's <paramref name="column"/>-th column.</summary>
    public object this[int column] => _many?[column] ?? _one!;

    public bool Equals(RowKey other)
    {
        if (_hash != other._hash) return false;
        if (_many is null) return Equals(_one, other._one);
        if (other._many is null || other._many.Length != _many.Length) return false;
        for (var i = 0; i < _many.Length; i++)
            if (!Equals(_many[i], other._many[i])) return false;
        return true;
    }

    public override bool Equals(object? obj) => obj is RowKey other && Equals(other);

    public override int GetHashCode() => _hash;

    /// <summary>The memory the key is counted at in a set: the set's entry, and each value with its content.</summary>
    public long Footprint
    {
        get
        {
            if (_many is null) return 64 + FootprintOf(_one!);
            long bytes = 64;
            foreach (var value in _many) bytes += FootprintOf(value);
            return bytes;
        }
    }

    private static long FootprintOf(object value) => 24 + value switch
    {
        string text => 2L * text.Length,
        RowKeyBytes binary => binary.Bytes.Length,
        _ => 0
    };
}

/// <summary>A binary key value, equal to another of the same bytes.</summary>
internal sealed class RowKeyBytes(byte[] bytes) : IEquatable<RowKeyBytes>
{
    public byte[] Bytes { get; } = bytes;

    public bool Equals(RowKeyBytes? other) => other is not null && Bytes.AsSpan().SequenceEqual(other.Bytes);

    public override bool Equals(object? obj) => Equals(obj as RowKeyBytes);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(Bytes);
        return hash.ToHashCode();
    }
}

/// <summary>
/// The reading of a key off a batch: the columns at <paramref name="positions"/>, each cell read through
/// <see cref="ArrowTypeMap.CompileValueReader"/> and put by <paramref name="canonical"/> in the one form its column's type
/// has, given the column's rank in the key and the value read.
/// </summary>
internal sealed class RowKeyReader(IReadOnlyList<int> positions, Func<int, object, object> canonical)
{
    /// <summary>
    /// The key of each row of <paramref name="batch"/>, or null for a row whose key holds a null; and, for such a row,
    /// the first key column that is null.
    /// </summary>
    public (RowKey? Key, int NullColumn)[] Read(RecordBatch batch)
    {
        var readers = new Func<int, object?>[positions.Count];
        for (var k = 0; k < readers.Length; k++)
            readers[k] = ArrowTypeMap.CompileValueReader(batch.Column(positions[k]), batch.Schema.GetFieldByIndex(positions[k]));

        var keys = new (RowKey?, int)[batch.Length];
        for (var row = 0; row < batch.Length; row++)
        {
            if (readers.Length == 1)
            {
                keys[row] = readers[0](row) is { } value ? (RowKey.Of(canonical(0, value)), -1) : (null, 0);
                continue;
            }

            var values = new object[readers.Length];
            var nullColumn = -1;
            for (var k = 0; k < values.Length && nullColumn < 0; k++)
            {
                if (readers[k](row) is { } value) values[k] = canonical(k, value);
                else nullColumn = k;
            }
            keys[row] = nullColumn < 0 ? (RowKey.Of(values), -1) : (null, nullColumn);
        }
        return keys;
    }
}
