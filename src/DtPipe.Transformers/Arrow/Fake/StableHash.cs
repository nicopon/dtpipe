using System.Buffers;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>
/// Fast, statelessly seedable 64-bit PRNG based on SplitMix64.
/// </summary>
internal struct SplitMix64
{
    private ulong _state;

    public SplitMix64(ulong seed)
    {
        _state = seed;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ulong Mix64(ulong z)
    {
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        return z ^ (z >> 31);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ulong NextUInt64()
    {
        _state += 0x9E3779B97F4A7C15UL;
        return Mix64(_state);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int NextInt(int maxExclusive)
    {
        if (maxExclusive <= 1) return 0;
        return (int)(((ulong)(uint)NextUInt64() * (ulong)(uint)maxExclusive) >> 32);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int NextInt(int minInclusive, int maxExclusive)
    {
        long range = (long)maxExclusive - minInclusive;
        if (range <= 1) return minInclusive;
        if (range <= uint.MaxValue)
            return minInclusive + (int)(((ulong)(uint)NextUInt64() * (ulong)range) >> 32);
        return minInclusive + (int)(NextUInt64() % (ulong)range);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long NextInt64(long maxExclusive)
    {
        if (maxExclusive <= 1) return 0;
        return (long)(NextUInt64() % (ulong)maxExclusive);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long NextInt64(long minInclusive, long maxExclusive)
    {
        ulong range = (ulong)(maxExclusive - minInclusive);
        if (range <= 1) return minInclusive;
        return minInclusive + (long)(NextUInt64() % range);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public double NextDouble() => (NextUInt64() >> 11) * (1.0 / (1UL << 53));

    public void NextBytes(Span<byte> destination)
    {
        int i = 0;
        while (i + 8 <= destination.Length)
        {
            ulong v = NextUInt64();
            MemoryMarshal.Write(destination.Slice(i, 8), in v);
            i += 8;
        }
        if (i < destination.Length)
        {
            ulong v = NextUInt64();
            while (i < destination.Length)
            {
                destination[i++] = (byte)v;
                v >>= 8;
            }
        }
    }
}

/// <summary>
/// Provides stable 32-bit and 64-bit hash computation for deterministic faker seeding.
/// </summary>
public static class StableHash
{
    private const uint FnvPrime = 16777619;
    private const uint FnvOffsetBasis = 2166136261;

    private const ulong Fnv64Prime = 1099511628211UL;
    private const ulong Fnv64OffsetBasis = 14695981039346656037UL;

    public static uint Compute(object? value)
    {
        if (value is null) return 0;

        if (value is int i) return Compute(i);
        if (value is long l) return Compute(l);
        if (value is string s) return ComputeFromString(s);

        return ComputeFromString(value.ToString()!);
    }

    public static uint Compute(int value)
    {
        unchecked
        {
            uint hash = FnvOffsetBasis;
            hash ^= (uint)(value & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 8) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 16) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 24) & 0xFF); hash *= FnvPrime;
            return hash;
        }
    }

    public static uint Compute(long value)
    {
        unchecked
        {
            uint hash = FnvOffsetBasis;
            hash ^= (uint)(value & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 8) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 16) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 24) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 32) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 40) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 48) & 0xFF); hash *= FnvPrime;
            hash ^= (uint)((value >> 56) & 0xFF); hash *= FnvPrime;
            return hash;
        }
    }

    public static uint ComputeFromString(string value)
    {
        unchecked
        {
            uint hash = FnvOffsetBasis;
            for (int i = 0; i < value.Length; i++)
            {
                char c = value[i];
                hash ^= (uint)(c & 0xFF);
                hash *= FnvPrime;
                hash ^= (uint)((c >> 8) & 0xFF);
                hash *= FnvPrime;
            }
            return hash;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong Compute64(ReadOnlySpan<byte> bytes)
    {
        ulong hash = Fnv64OffsetBasis;
        for (int i = 0; i < bytes.Length; i++)
        {
            hash ^= bytes[i];
            hash *= Fnv64Prime;
        }
        return SplitMix64.Mix64(hash);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong Compute64(long value) => SplitMix64.Mix64(unchecked((ulong)value));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong Compute64(ulong value) => SplitMix64.Mix64(value);

    internal static ulong Compute64CaseInsensitive(string value)
    {
        ulong hash = Fnv64OffsetBasis;
        for (int i = 0; i < value.Length; i++)
        {
            char c = char.ToLowerInvariant(value[i]);
            hash ^= (byte)(c & 0xFF);
            hash *= Fnv64Prime;
            hash ^= (byte)(c >> 8);
            hash *= Fnv64Prime;
        }
        return SplitMix64.Mix64(hash);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong Combine64(ulong accumulator, int laneIndex, ulong value)
        => SplitMix64.Mix64(accumulator ^ value ^ unchecked((ulong)(laneIndex + 1) * 0x9E3779B97F4A7C15UL));
}

/// <summary>
/// Extracts 64-bit deterministic row seed keys directly from Arrow column buffers without boxing
/// or a managed string allocation per row.
/// <para>
/// A key is a function of the value <see cref="ArrowTypeMap.CompileValueReader"/> reads from the
/// column, never of how the column stores it: one value is one key whatever its integer width, its
/// timestamp unit or zone, its date or time width or its dictionary encoding. A text hashes as its
/// UTF-8 bytes, a date, a time of day, a wall clock and an instant as the ticks of the moment they
/// name, so that <c>--fake-seed-column</c> keeps a join between two tables whose columns store the
/// value apart.
/// </para>
/// </summary>
internal static class ArrowSeedKeyExtractor
{
    internal const ulong InitialAccumulator = 0x9E3779B97F4A7C15UL;
    internal const ulong NullLaneSentinel = 0xD6E8FEB86659FD93UL;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong ComputeDecimal64(decimal value)
    {
        var bare = DecimalWidth.Bare(value);
        if (bare == 0m) bare = 0m;
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(bare, bits);
        return StableHash.Compute64(MemoryMarshal.AsBytes(bits));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong DoubleKey(double value) => StableHash.Compute64(value == 0.0 ? 0L : BitConverter.DoubleToInt64Bits(value));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong FloatKey(float value) => StableHash.Compute64(value == 0.0f ? 0L : BitConverter.SingleToInt32Bits(value));

    /// <summary>A date is the ticks of its midnight, as a <see cref="DateTime"/> of that day would be.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong DateKey(DateOnly value) => StableHash.Compute64(value.DayNumber * TimeSpan.TicksPerDay);

    /// <summary>
    /// A <see cref="DateTime"/> is its own ticks: a wall clock has no zone to apply, and an instant
    /// marked local is read as the UTC moment it names, so that the host's zone is never in a key.
    /// </summary>
    private static ulong DateTimeKey(DateTime value)
        => StableHash.Compute64(value.Kind == DateTimeKind.Local ? value.ToUniversalTime().Ticks : value.Ticks);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong InstantKey(DateTimeOffset value) => StableHash.Compute64(value.UtcTicks);

    /// <summary>A time of day is its ticks since midnight, whole seconds and fraction included.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong TimeKey(TimeOnly value) => StableHash.Compute64(value.Ticks);

    private static ulong StringKey(string value)
    {
        int maxBytes = Encoding.UTF8.GetMaxByteCount(value.Length);
        if (maxBytes <= 512)
        {
            Span<byte> buffer = stackalloc byte[maxBytes];
            int written = Encoding.UTF8.GetBytes(value, buffer);
            return StableHash.Compute64(buffer[..written]);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            int written = Encoding.UTF8.GetBytes(value, rented);
            return StableHash.Compute64(rented.AsSpan(0, written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong GuidKey(Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        value.TryWriteBytes(bytes, bigEndian: true, out _);
        return StableHash.Compute64(bytes);
    }

    /// <summary>
    /// The key of a value read as a boxed object, which is the one <see cref="CompileKey"/> gives a cell it reads in place.
    /// </summary>
    private static ulong HashValue(object value) => value switch
    {
        string s => StringKey(s),
        bool b => StableHash.Compute64(b ? 1UL : 0UL),
        sbyte v => StableHash.Compute64((long)v),
        short v => StableHash.Compute64((long)v),
        int v => StableHash.Compute64((long)v),
        long v => StableHash.Compute64(v),
        byte v => StableHash.Compute64((long)v),
        ushort v => StableHash.Compute64((long)v),
        uint v => StableHash.Compute64((long)v),
        ulong v => StableHash.Compute64(v),
        double v => DoubleKey(v),
        float v => FloatKey(v),
        decimal v => ComputeDecimal64(v),
        DateOnly v => DateKey(v),
        DateTime v => DateTimeKey(v),
        DateTimeOffset v => InstantKey(v),
        TimeOnly v => TimeKey(v),
        Guid v => GuidKey(v),
        byte[] v => StableHash.Compute64(v),
        System.Collections.IDictionary d => DictionaryKey(d),
        System.Collections.IEnumerable l => CollectionKey(l),
        _ => DisplayKey(value)
    };

    /// <summary>The key of a value with no form of its own: the UTF-16 bytes of its text.</summary>
    private static ulong DisplayKey(object value)
    {
        var text = value switch
        {
            string s => s,
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? string.Empty,
        };
        return StableHash.Compute64(MemoryMarshal.AsBytes(text.AsSpan()));
    }

    /// <summary>
    /// The key of a dictionary/map: each (key, value) pair hashed in reading order without boxing
    /// <see cref="System.Collections.DictionaryEntry"/> or allocating pair arrays.
    /// </summary>
    private static ulong DictionaryKey(System.Collections.IDictionary dictionary)
    {
        ulong acc = InitialAccumulator;
        int position = 0;
        var enumerator = dictionary.GetEnumerator();
        try
        {
            while (enumerator.MoveNext())
            {
                var key = enumerator.Key;
                var val = enumerator.Value;
                ulong pair = InitialAccumulator;
                pair = StableHash.Combine64(pair, 0, key is null ? NullLaneSentinel : HashValue(key));
                pair = StableHash.Combine64(pair, 1, val is null ? NullLaneSentinel : HashValue(val));
                acc = StableHash.Combine64(acc, position++, pair);
            }
        }
        finally
        {
            (enumerator as IDisposable)?.Dispose();
        }
        return acc;
    }

    /// <summary>
    /// The key of a list or struct: its elements' keys in reading order, each under its position,
    /// so that two values that differ in an element differ in key. The text of such a value is its type's name.
    /// </summary>
    private static ulong CollectionKey(System.Collections.IEnumerable items)
    {
        ulong acc = InitialAccumulator;
        int position = 0;
        foreach (var item in items)
        {
            ulong element = item is null ? NullLaneSentinel : HashValue(item);
            acc = StableHash.Combine64(acc, position++, element);
        }

        return acc;
    }

    public static void FillRowKeys(RecordBatch batch, int[] seedColumnIndices, ulong[] keys, bool[] hasKey)
    {
        int rowCount = batch.Length;
        keys.AsSpan(0, rowCount).Fill(InitialAccumulator);
        hasKey.AsSpan(0, rowCount).Clear();

        for (int lane = 0; lane < seedColumnIndices.Length; lane++)
        {
            int colIdx = seedColumnIndices[lane];
            var array = batch.Column(colIdx);
            var field = batch.Schema.GetFieldByIndex(colIdx);
            AccumulateColumn(array, field, lane, rowCount, keys, hasKey);
        }
    }

    private static void AccumulateColumn(IArrowArray array, Field field, int lane, int rowCount, ulong[] keys, bool[] hasKey)
    {
        var keyOf = CompileKey(array, field);
        for (int i = 0; i < rowCount; i++)
        {
            var key = keyOf(i);
            keys[i] = StableHash.Combine64(keys[i], lane, key ?? NullLaneSentinel);
            if (key is not null) hasKey[i] = true;
        }
    }

    /// <summary>
    /// The key of a cell, null for a null one: <see cref="HashValue"/> of what <see cref="ArrowTypeMap.CompileValueReader"/>
    /// reads. A type is named here only to spare that reading its boxed value or its copy, never to key a cell otherwise.
    /// </summary>
    private static Func<int, ulong?> CompileKey(IArrowArray array, Field field)
    {
        switch (array)
        {
            case Int64Array a: return i => a.GetValue(i) is { } v ? StableHash.Compute64(v) : null;
            case Int32Array a: return i => a.GetValue(i) is { } v ? StableHash.Compute64((long)v) : null;
            case Int16Array a: return i => a.GetValue(i) is { } v ? StableHash.Compute64((long)v) : null;
            case Int8Array a when !field.HasMetadata: return i => a.GetValue(i) is { } v ? StableHash.Compute64((long)v) : null;
            case UInt64Array a: return i => a.GetValue(i) is { } v ? StableHash.Compute64(v) : null;
            case UInt32Array a: return i => a.GetValue(i) is { } v ? StableHash.Compute64((long)v) : null;
            case UInt16Array a: return i => a.GetValue(i) is { } v ? StableHash.Compute64((long)v) : null;
            case UInt8Array a: return i => a.GetValue(i) is { } v ? StableHash.Compute64((long)v) : null;
            case DoubleArray a: return i => a.GetValue(i) is { } v ? DoubleKey(v) : null;
            case FloatArray a: return i => a.GetValue(i) is { } v ? FloatKey(v) : null;
            case BooleanArray a: return i => a.GetValue(i) is { } v ? StableHash.Compute64(v ? 1UL : 0UL) : null;
            case Date32Array a: return i => a.GetDateOnly(i) is { } v ? DateKey(v) : null;
            case TimestampArray a: return i => a.GetTimestamp(i) is { } v ? InstantKey(v) : null;
            case Decimal128Array a: return i => a.IsNull(i) ? null : WideDecimalKey(a, i);

            // A text too: its key is that of the bytes its buffer holds.
            case BinaryArray a: return i => a.IsNull(i) ? null : StableHash.Compute64(a.GetBytes(i));

            // A decimal derives from it, and its bytes depend on its scale.
            case FixedSizeBinaryArray { Data.DataType.TypeId: ArrowTypeId.FixedSizedBinary } a: return i => a.IsNull(i) ? null : StableHash.Compute64(a.GetBytes(i));

            default:
                var read = ArrowTypeMap.CompileValueReader(array, field);
                return i => read(i) is { } value ? HashValue(value) : null;
        }
    }

    // A decimal past what .NET's holds is keyed on its bytes.
    private static ulong WideDecimalKey(Decimal128Array array, int row)
    {
        try { return ComputeDecimal64(array.GetValue(row)!.Value); }
        catch (OverflowException) { return StableHash.Compute64(array.GetBytes(row)); }
    }
}
