using System.Buffers.Binary;
using System.Numerics;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// The rows of a data file a deletion vector removes: a set of 64-bit row positions, counted from zero in the file,
/// read from the portable RoaringBitmap serialization the protocol fixes (<c>PROTOCOL.md</c>, "Deletion Vector Format").
/// </summary>
/// <remarks>
/// The bitmap stays in the form it was written in, a sorted array, a bit set or runs per 16-bit block, so a lookup
/// costs a search in one block and nothing is expanded to a list of positions.
/// </remarks>
internal sealed class DeltaDeletedRows
{
    /// <summary>The first four bytes of a deletion vector, little endian: the format's magic number.</summary>
    public const int MagicNumber = 1681511377;

    private const int SerialCookieNoRun = 12346;
    private const int SerialCookie = 12347;
    private const int NoOffsetThreshold = 4;
    private const int ArrayContainerLimit = 4096;
    private const int BitmapWords = 1024;

    private readonly List<(uint Key, Block[] Blocks)> _buckets;

    private DeltaDeletedRows(List<(uint Key, Block[] Blocks)> buckets, long cardinality)
    {
        _buckets = buckets;
        Cardinality = cardinality;
    }

    /// <summary>How many rows the set holds.</summary>
    public long Cardinality { get; }

    /// <summary>True when the row at <paramref name="position"/> of the file is removed.</summary>
    public bool Contains(long position)
    {
        var high = (uint)((ulong)position >> 32);
        var bucket = FindBucket(high);
        if (bucket < 0) return false;

        var blocks = _buckets[bucket].Blocks;
        var low = (uint)position;
        var key = (ushort)(low >> 16);
        var lo = 0;
        var hi = blocks.Length - 1;
        while (lo <= hi)
        {
            var mid = (lo + hi) >>> 1;
            if (blocks[mid].Key == key) return blocks[mid].Contains((ushort)low);
            if (blocks[mid].Key < key) lo = mid + 1; else hi = mid - 1;
        }
        return false;
    }

    private int FindBucket(uint key)
    {
        var lo = 0;
        var hi = _buckets.Count - 1;
        while (lo <= hi)
        {
            var mid = (lo + hi) >>> 1;
            if (_buckets[mid].Key == key) return mid;
            if (_buckets[mid].Key < key) lo = mid + 1; else hi = mid - 1;
        }
        return -1;
    }

    /// <summary>The set a serialized deletion vector holds: the magic number, then a 64-bit portable bitmap.</summary>
    /// <exception cref="InvalidDataException">The bytes are not a deletion vector of the protocol.</exception>
    public static DeltaDeletedRows Parse(ReadOnlySpan<byte> bytes)
    {
        var cursor = new Cursor(bytes);
        if (cursor.Int32() != MagicNumber)
            throw new InvalidDataException("it does not start with the deletion vector magic number");

        var bucketCount = cursor.UInt64();
        // Each bucket takes at least a key and a container count.
        if (bucketCount > (ulong)(bytes.Length / 8))
            throw new InvalidDataException("it declares more buckets than it has bytes");

        var buckets = new List<(uint, Block[])>((int)bucketCount);
        long cardinality = 0;
        long previous = -1;
        for (ulong i = 0; i < bucketCount; i++)
        {
            var key = cursor.UInt32();
            if (key <= previous)
                throw new InvalidDataException("its buckets are not in ascending order of key");
            // The high 32 bits of a row position, which is never negative.
            if (key > int.MaxValue)
                throw new InvalidDataException("it holds a row position past the largest a file can have");
            previous = key;

            var blocks = ReadBucket(ref cursor);
            foreach (var block in blocks) cardinality += block.Cardinality;
            buckets.Add((key, blocks));
        }
        return new DeltaDeletedRows(buckets, cardinality);
    }

    private static Block[] ReadBucket(ref Cursor cursor)
    {
        var cookie = cursor.UInt32();
        bool hasRuns;
        int size;
        if ((cookie & 0xFFFF) == SerialCookie)
        {
            hasRuns = true;
            size = (int)(cookie >> 16) + 1;
        }
        else if (cookie == SerialCookieNoRun)
        {
            hasRuns = false;
            size = checked((int)cursor.UInt32());
        }
        else
        {
            throw new InvalidDataException("one of its bitmaps starts with a cookie the RoaringBitmap format does not define");
        }
        if (size > 1 << 16) throw new InvalidDataException("one of its bitmaps holds more than 65536 blocks");

        var runFlags = hasRuns ? cursor.Take((size + 7) / 8) : [];
        var keys = new ushort[size];
        var cardinalities = new int[size];
        for (var i = 0; i < size; i++)
        {
            keys[i] = cursor.UInt16();
            cardinalities[i] = cursor.UInt16() + 1;
            if (i > 0 && keys[i] <= keys[i - 1])
                throw new InvalidDataException("the blocks of one of its bitmaps are not in ascending order of key");
        }
        // The offsets of the blocks: the blocks follow one another, so they tell nothing more.
        if (!hasRuns || size >= NoOffsetThreshold) cursor.Take(checked(size * 4));

        var blocks = new Block[size];
        for (var i = 0; i < size; i++)
        {
            var isRun = hasRuns && (runFlags[i / 8] & (1 << (i % 8))) != 0;
            if (isRun)
            {
                var runCount = cursor.UInt16();
                var runs = new ushort[runCount * 2];
                var total = 0;
                for (var r = 0; r < runCount; r++)
                {
                    runs[2 * r] = cursor.UInt16();
                    runs[2 * r + 1] = cursor.UInt16();
                    total += runs[2 * r + 1] + 1;
                    if (runs[2 * r] + runs[2 * r + 1] > ushort.MaxValue)
                        throw new InvalidDataException("one of its runs leaves its block");
                }
                blocks[i] = new Block(keys[i], BlockKind.Runs, runs, null, total);
            }
            else if (cardinalities[i] > ArrayContainerLimit)
            {
                var words = new ulong[BitmapWords];
                var total = 0;
                for (var w = 0; w < BitmapWords; w++)
                {
                    words[w] = cursor.UInt64();
                    total += BitOperations.PopCount(words[w]);
                }
                blocks[i] = new Block(keys[i], BlockKind.Bits, null, words, total);
            }
            else
            {
                var values = new ushort[cardinalities[i]];
                for (var v = 0; v < values.Length; v++)
                    values[v] = cursor.UInt16();
                blocks[i] = new Block(keys[i], BlockKind.Array, values, null, values.Length);
            }
        }
        return blocks;
    }

    private enum BlockKind
    {
        Array,
        Bits,
        Runs,
    }

    /// <summary>The values of one 16-bit block: a sorted array, a bit set, or runs as (start, length - 1) pairs.</summary>
    private sealed record Block(ushort Key, BlockKind Kind, ushort[]? Values, ulong[]? Words, int Cardinality)
    {
        public bool Contains(ushort value)
        {
            switch (Kind)
            {
                case BlockKind.Array:
                    return Array.BinarySearch(Values!, value) >= 0;

                case BlockKind.Bits:
                    return (Words![value >> 6] & (1UL << (value & 63))) != 0;

                default:
                    var lo = 0;
                    var hi = Values!.Length / 2 - 1;
                    while (lo <= hi)
                    {
                        var mid = (lo + hi) >>> 1;
                        var start = Values[2 * mid];
                        if (value < start) hi = mid - 1;
                        else if (value > start + Values[2 * mid + 1]) lo = mid + 1;
                        else return true;
                    }
                    return false;
            }
        }
    }

    /// <summary>A little-endian reader over bytes that refuses to read past their end.</summary>
    private ref struct Cursor(ReadOnlySpan<byte> bytes)
    {
        private readonly ReadOnlySpan<byte> _bytes = bytes;
        private int _position;

        public ReadOnlySpan<byte> Take(int count)
        {
            if (count < 0 || count > _bytes.Length - _position)
                throw new InvalidDataException("it ends before its data does");
            var slice = _bytes.Slice(_position, count);
            _position += count;
            return slice;
        }

        public ushort UInt16() => BinaryPrimitives.ReadUInt16LittleEndian(Take(2));

        public uint UInt32() => BinaryPrimitives.ReadUInt32LittleEndian(Take(4));

        public int Int32() => BinaryPrimitives.ReadInt32LittleEndian(Take(4));

        public ulong UInt64() => BinaryPrimitives.ReadUInt64LittleEndian(Take(8));
    }
}
