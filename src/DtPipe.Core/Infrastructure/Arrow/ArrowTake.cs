using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;

namespace DtPipe.Core.Infrastructure.Arrow;

/// <summary>
/// The rows of an array at given positions, gathered buffer by buffer. A value is copied as its bytes are
/// stored and never read into a CLR value to be written back, so the result holds what the source holds:
/// a timestamp's nanoseconds, a decimal wider than <see cref="decimal"/>, a type no builder makes. A step
/// that keeps or repeats chosen rows of a batch gathers through it; a cut that keeps the first rows stays a
/// view of the same buffers.
/// </summary>
/// <remarks>
/// A position names a row of the source; the same row may be named several times and in any order, and a
/// negative position takes a null. The result is new buffers the caller owns, except a dictionary's values,
/// which the result shares through <see cref="ArrowOwnership.RetainArray"/>: the source can be disposed
/// first. The result's type is the source's own instance, so a field that described the source describes
/// the result.
/// </remarks>
public static class ArrowTake
{
    /// <summary>
    /// Whether <see cref="Take(IArrowArray, ReadOnlySpan{int}, MemoryAllocator?)"/> gathers a column of
    /// <paramref name="type"/>: a fixed-width value, a boolean, a <c>utf8</c> or <c>binary</c> value under
    /// 32- or 64-bit offsets, a list under either, a map, a fixed-size list or a struct of such values, a
    /// <c>null</c> column, or a dictionary. A view, a union or a run-end encoded column is refused.
    /// </summary>
    public static bool CanTake(IArrowType type) => type.TypeId switch
    {
        ArrowTypeId.Null or ArrowTypeId.Boolean or ArrowTypeId.String or ArrowTypeId.LargeString
            or ArrowTypeId.Binary or ArrowTypeId.LargeBinary or ArrowTypeId.Dictionary => true,
        ArrowTypeId.List => CanTake(((ListType)type).ValueDataType),
        ArrowTypeId.LargeList => CanTake(((LargeListType)type).ValueDataType),
        ArrowTypeId.FixedSizeList => CanTake(((FixedSizeListType)type).ValueDataType),
        ArrowTypeId.Map => CanTake(((MapType)type).KeyField.DataType) && CanTake(((MapType)type).ValueField.DataType),
        ArrowTypeId.Struct => ((StructType)type).Fields.All(f => CanTake(f.DataType)),
        _ => ByteWidth(type) > 0,
    };

    /// <summary>
    /// The rows of <paramref name="source"/> at <paramref name="positions"/>, a negative position taking a
    /// null. The caller keeps <paramref name="source"/> and owns the result.
    /// </summary>
    /// <exception cref="NotSupportedException">The source holds a type <see cref="CanTake"/> refuses, named.</exception>
    /// <exception cref="ArgumentOutOfRangeException">A position is past the end of the source.</exception>
    public static IArrowArray Take(IArrowArray source, ReadOnlySpan<int> positions, MemoryAllocator? allocator = null)
    {
        Refuse(source.Data.DataType);
        return global::Apache.Arrow.ArrowArrayFactory.BuildArray(
            Take(source.Data, positions, allocator ?? MemoryAllocator.Default.Value));
    }

    /// <summary>
    /// <paramref name="batch"/>'s rows at <paramref name="positions"/>, under the same schema. The caller
    /// keeps <paramref name="batch"/> and owns the result; a column that fails disposes the ones gathered
    /// before it.
    /// </summary>
    public static RecordBatch Take(RecordBatch batch, ReadOnlySpan<int> positions, MemoryAllocator? allocator = null)
    {
        var columns = new IArrowArray[batch.ColumnCount];
        int built = 0;
        try
        {
            for (; built < columns.Length; built++)
                columns[built] = Take(batch.Column(built), positions, allocator);
        }
        catch
        {
            for (int i = 0; i < built; i++)
                columns[i].Dispose();
            throw;
        }
        return new RecordBatch(batch.Schema, columns, positions.Length);
    }

    // Refuses before anything is allocated, naming the innermost type with no gathering.
    private static void Refuse(IArrowType type)
    {
        switch (type.TypeId)
        {
            case ArrowTypeId.List: Refuse(((ListType)type).ValueDataType); return;
            case ArrowTypeId.LargeList: Refuse(((LargeListType)type).ValueDataType); return;
            case ArrowTypeId.Map:
                Refuse(((MapType)type).KeyField.DataType);
                Refuse(((MapType)type).ValueField.DataType);
                return;
            case ArrowTypeId.FixedSizeList: Refuse(((FixedSizeListType)type).ValueDataType); return;
            case ArrowTypeId.Struct:
                foreach (var field in ((StructType)type).Fields) Refuse(field.DataType);
                return;
        }
        if (!CanTake(type))
            throw new NotSupportedException($"Rows of an Arrow {ArrowTypeMap.Spell(type)} array cannot be gathered by position.");
    }

    private static ArrayData Take(ArrayData source, ReadOnlySpan<int> positions, MemoryAllocator allocator)
    {
        if (positions.ContainsAnyInRange(source.Length, int.MaxValue))
            throw new ArgumentOutOfRangeException(nameof(positions), $"A position is past the end of an array of {source.Length} rows.");

        var type = source.DataType;
        // A null column has no validity bitmap to read: every row is null, and it holds nothing to gather.
        if (type.TypeId == ArrowTypeId.Null)
            return new ArrayData(type, positions.Length, positions.Length, 0, new NullArray(positions.Length).Data.Buffers);

        var validity = Validity(source, positions, out int nullCount);
        switch (type.TypeId)
        {
            case ArrowTypeId.Boolean:
                return new ArrayData(type, positions.Length, nullCount, 0,
                    [Build(validity, allocator), GatherBits(source, positions, allocator)]);

            case ArrowTypeId.String:
            case ArrowTypeId.Binary:
                return GatherVariable<int>(source, positions, validity, nullCount, allocator);

            case ArrowTypeId.LargeString:
            case ArrowTypeId.LargeBinary:
                return GatherVariable<long>(source, positions, validity, nullCount, allocator);

            // A map is laid out as a list of its entries, a struct of the key and the value.
            case ArrowTypeId.List:
            case ArrowTypeId.Map:
                return GatherList<int>(source, positions, validity, nullCount, allocator);

            case ArrowTypeId.LargeList:
                return GatherList<long>(source, positions, validity, nullCount, allocator);

            case ArrowTypeId.FixedSizeList:
                {
                    int size = ((FixedSizeListType)type).ListSize;
                    var childPositions = new int[positions.Length * size];
                    for (int k = 0; k < positions.Length; k++)
                    {
                        var slots = childPositions.AsSpan(k * size, size);
                        int i = positions[k];
                        if (i < 0) slots.Fill(-1);
                        else for (int j = 0; j < size; j++) slots[j] = (source.Offset + i) * size + j;
                    }
                    var child = Take(source.Children[0], childPositions, allocator);
                    return new ArrayData(type, positions.Length, nullCount, 0, [Build(validity, allocator)], [child]);
                }

            case ArrowTypeId.Struct:
                {
                    // A struct's offset applies to its children, which are not sliced with it.
                    var childPositions = new int[positions.Length];
                    for (int k = 0; k < positions.Length; k++)
                        childPositions[k] = positions[k] < 0 ? -1 : source.Offset + positions[k];

                    var children = new ArrayData[source.Children.Length];
                    int built = 0;
                    try
                    {
                        for (; built < children.Length; built++)
                            children[built] = Take(source.Children[built], childPositions, allocator);
                    }
                    catch
                    {
                        for (int j = 0; j < built; j++) children[j].Dispose();
                        throw;
                    }
                    return new ArrayData(type, positions.Length, nullCount, 0, [Build(validity, allocator)], children);
                }

            case ArrowTypeId.Dictionary:
                {
                    // The indices are gathered; the values stay where they are, retained by the result.
                    var indexWidth = ByteWidth(((DictionaryType)type).IndexType);
                    var indices = GatherFixed(source, positions, indexWidth, allocator);
                    var values = ArrowOwnership.RetainArray(global::Apache.Arrow.ArrowArrayFactory.BuildArray(source.Dictionary)).Data;
                    return new ArrayData(type, positions.Length, nullCount, 0, [Build(validity, allocator), indices], null, values);
                }

            default:
                return new ArrayData(type, positions.Length, nullCount, 0,
                    [Build(validity, allocator), GatherFixed(source, positions, ByteWidth(type), allocator)]);
        }
    }

    // The width in bytes of a value stored in place, 0 for any other layout.
    private static int ByteWidth(IArrowType type) => type.TypeId switch
    {
        ArrowTypeId.Int8 or ArrowTypeId.UInt8 or ArrowTypeId.Int16 or ArrowTypeId.UInt16
            or ArrowTypeId.Int32 or ArrowTypeId.UInt32 or ArrowTypeId.Int64 or ArrowTypeId.UInt64
            or ArrowTypeId.HalfFloat or ArrowTypeId.Float or ArrowTypeId.Double
            or ArrowTypeId.Date32 or ArrowTypeId.Date64 or ArrowTypeId.Time32 or ArrowTypeId.Time64
            or ArrowTypeId.Timestamp or ArrowTypeId.Duration or ArrowTypeId.Interval => ((FixedWidthType)type).BitWidth / 8,
        ArrowTypeId.FixedSizedBinary or ArrowTypeId.Decimal32 or ArrowTypeId.Decimal64
            or ArrowTypeId.Decimal128 or ArrowTypeId.Decimal256 => ((FixedSizeBinaryType)type).ByteWidth,
        _ => 0,
    };

    // Row k is valid when its position is not negative and the source row it names is valid. Null when
    // every row is, which Arrow spells with an empty buffer.
    private static ArrowBuffer.Builder<byte>? Validity(ArrayData source, ReadOnlySpan<int> positions, out int nullCount)
    {
        var bitmap = source.Buffers[0];
        bool sourceHasNulls = !bitmap.IsEmpty && source.GetNullCount() != 0;
        if (!sourceHasNulls && !positions.ContainsAnyInRange(int.MinValue, -1))
        {
            nullCount = 0;
            return null;
        }

        var from = bitmap.Span;
        var bits = new ArrowBuffer.Builder<byte>(BitUtility.ByteCount(positions.Length));
        bits.Resize(BitUtility.ByteCount(positions.Length));
        var to = bits.Span;
        to.Clear();
        int valid = 0;
        for (int k = 0; k < positions.Length; k++)
        {
            int i = positions[k];
            if (i >= 0 && (!sourceHasNulls || BitUtility.GetBit(from, source.Offset + i)))
            {
                to[k >> 3] |= (byte)(1 << (k & 7));
                valid++;
            }
        }
        nullCount = positions.Length - valid;
        return bits;
    }

    private static bool IsValid(ArrowBuffer.Builder<byte>? validity, int row)
        => validity is null || BitUtility.GetBit(validity.Span, row);

    private static ArrowBuffer Build(ArrowBuffer.Builder<byte>? validity, MemoryAllocator allocator)
        => validity?.Build(allocator) ?? ArrowBuffer.Empty;

    private static ArrowBuffer GatherBits(ArrayData source, ReadOnlySpan<int> positions, MemoryAllocator allocator)
    {
        var from = source.Buffers[1].Span;
        var bits = new ArrowBuffer.Builder<byte>(BitUtility.ByteCount(positions.Length));
        bits.Resize(BitUtility.ByteCount(positions.Length));
        var to = bits.Span;
        to.Clear();
        for (int k = 0; k < positions.Length; k++)
        {
            int i = positions[k];
            if (i >= 0 && BitUtility.GetBit(from, source.Offset + i))
                to[k >> 3] |= (byte)(1 << (k & 7));
        }
        return bits.Build(allocator);
    }

    private static ArrowBuffer GatherFixed(ArrayData source, ReadOnlySpan<int> positions, int width, MemoryAllocator allocator)
    {
        var from = source.Buffers[1].Span.Slice(source.Offset * width);
        var values = new ArrowBuffer.Builder<byte>(positions.Length * width);
        values.Resize(positions.Length * width);
        var to = values.Span;
        switch (width)
        {
            case 1: Gather(from, to, positions); break;
            case 2: Gather(MemoryMarshal.Cast<byte, short>(from), MemoryMarshal.Cast<byte, short>(to), positions); break;
            case 4: Gather(MemoryMarshal.Cast<byte, int>(from), MemoryMarshal.Cast<byte, int>(to), positions); break;
            case 8: Gather(MemoryMarshal.Cast<byte, long>(from), MemoryMarshal.Cast<byte, long>(to), positions); break;
            case 16: Gather(MemoryMarshal.Cast<byte, Int128>(from), MemoryMarshal.Cast<byte, Int128>(to), positions); break;
            default:
                for (int k = 0; k < positions.Length; k++)
                {
                    var slot = to.Slice(k * width, width);
                    int i = positions[k];
                    if (i < 0) slot.Clear();
                    else from.Slice(i * width, width).CopyTo(slot);
                }
                break;
        }
        return values.Build(allocator);
    }

    private static void Gather<T>(ReadOnlySpan<T> from, Span<T> to, ReadOnlySpan<int> positions) where T : unmanaged
    {
        for (int k = 0; k < positions.Length; k++)
        {
            int i = positions[k];
            to[k] = i < 0 ? default : from[i];
        }
    }

    // A source of no rows may carry no offsets at all; every position taken from it is then a null. An
    // offset of either width indexes a buffer no longer than an int counts, so it reads as an int.
    private static ReadOnlySpan<TOffset> Offsets<TOffset>(ArrayData source) where TOffset : unmanaged
        => source.Length == 0
            ? ReadOnlySpan<TOffset>.Empty
            : MemoryMarshal.Cast<byte, TOffset>(source.Buffers[1].Span).Slice(source.Offset, source.Length + 1);

    // The child rows or bytes the kept rows hold, refused past what one array holds.
    private static int Total<TOffset>(ArrayData source, ReadOnlySpan<TOffset> offsets, ReadOnlySpan<int> positions,
        ArrowBuffer.Builder<byte>? validity, string unit) where TOffset : unmanaged, IBinaryInteger<TOffset>
    {
        long total = 0;
        for (int k = 0; k < positions.Length; k++)
        {
            if (!IsValid(validity, k)) continue;
            int i = positions[k];
            total += long.CreateTruncating(offsets[i + 1] - offsets[i]);
        }
        if (total > int.MaxValue)
            throw new OverflowException($"The gathered rows of a {ArrowTypeMap.Spell(source.DataType)} array hold {total} {unit}, past what one array holds.");
        return (int)total;
    }

    // utf8 and binary, under either offset width: each kept row's bytes, end to end, under new offsets of
    // the same width. A null row keeps no bytes, even where the source's offsets give it some.
    private static ArrayData GatherVariable<TOffset>(ArrayData source, ReadOnlySpan<int> positions,
        ArrowBuffer.Builder<byte>? validity, int nullCount, MemoryAllocator allocator)
        where TOffset : unmanaged, IBinaryInteger<TOffset>
    {
        var offsets = Offsets<TOffset>(source);
        var data = source.Buffers[2].Span;
        int total = Total(source, offsets, positions, validity, "bytes");

        var outOffsets = new ArrowBuffer.Builder<TOffset>(positions.Length + 1);
        outOffsets.Resize(positions.Length + 1);
        var ends = outOffsets.Span;
        var bytes = new ArrowBuffer.Builder<byte>(total);
        bytes.Resize(total);
        var to = bytes.Span;

        int end = 0;
        ends[0] = TOffset.Zero;
        for (int k = 0; k < positions.Length; k++)
        {
            if (IsValid(validity, k))
            {
                int i = positions[k];
                int start = int.CreateTruncating(offsets[i]);
                int length = int.CreateTruncating(offsets[i + 1]) - start;
                data.Slice(start, length).CopyTo(to.Slice(end));
                end += length;
            }
            ends[k + 1] = TOffset.CreateTruncating(end);
        }

        return new ArrayData(source.DataType, positions.Length, nullCount, 0,
            [Build(validity, allocator), outOffsets.Build(allocator), bytes.Build(allocator)]);
    }

    // A list under either offset width, or a map: the child rows of each kept row, gathered in turn, under
    // new offsets of the same width. A null row keeps none.
    private static ArrayData GatherList<TOffset>(ArrayData source, ReadOnlySpan<int> positions,
        ArrowBuffer.Builder<byte>? validity, int nullCount, MemoryAllocator allocator)
        where TOffset : unmanaged, IBinaryInteger<TOffset>
    {
        var offsets = Offsets<TOffset>(source);
        var childPositions = new int[Total(source, offsets, positions, validity, "elements")];
        var outOffsets = new ArrowBuffer.Builder<TOffset>(positions.Length + 1);
        outOffsets.Resize(positions.Length + 1);
        var ends = outOffsets.Span;

        int end = 0;
        ends[0] = TOffset.Zero;
        for (int k = 0; k < positions.Length; k++)
        {
            if (IsValid(validity, k))
            {
                int i = positions[k];
                for (int j = int.CreateTruncating(offsets[i]), stop = int.CreateTruncating(offsets[i + 1]); j < stop; j++)
                    childPositions[end++] = j;
            }
            ends[k + 1] = TOffset.CreateTruncating(end);
        }

        var child = Take(source.Children[0], childPositions, allocator);
        return new ArrayData(source.DataType, positions.Length, nullCount, 0,
            [Build(validity, allocator), outOffsets.Build(allocator)], [child]);
    }
}
