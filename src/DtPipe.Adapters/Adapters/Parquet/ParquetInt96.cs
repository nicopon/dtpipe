using DtPipe.Core.Infrastructure.Arrow;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Schema;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// The timestamps a file stores as INT96: the nanoseconds of the day on 8 bytes, then the Julian day on 4, both
/// little-endian. They are wall clocks counted in microseconds, and one that says more is refused, never rounded.
/// </summary>
internal static class ParquetInt96
{
    /// <summary>The cause a refusal gives for a moment finer than the microsecond.</summary>
    public const string Finer = "digits below the microsecond";

    private const int Width = 12;
    private const long EpochDay = 2_440_588;
    private const long MicrosecondsPerDay = 86_400_000_000;

    /// <summary><paramref name="stored"/> with a timestamp for each INT96 of <paramref name="column"/>, itself when it has none.</summary>
    public static Field Of(SchemaNode column, Field stored)
    {
        // A leaf of the file is a leaf of the Arrow field, in the same order.
        var leaves = new Queue<bool>(Leaves(column).Select(leaf => leaf.Element.Type == PhysicalType.Int96));
        return leaves.Contains(true) ? Moments(stored, leaves) : stored;
    }

    private static IEnumerable<SchemaNode> Leaves(SchemaNode node) => node.IsLeaf ? [node] : node.Children.SelectMany(Leaves);

    private static Field Moments(Field field, Queue<bool> leaves)
    {
        var type = field.DataType is NestedType
            ? ArrowRetype.With(field.DataType, child => Moments(child, leaves))
            : leaves.Dequeue() && field.DataType is FixedSizeBinaryType { ByteWidth: Width }
                ? new TimestampType(TimeUnit.Microsecond, (string?)null)
                : field.DataType;
        return ReferenceEquals(type, field.DataType) ? field : new Field(field.Name, type, field.IsNullable, field.Metadata);
    }

    /// <summary>
    /// <paramref name="array"/> as <paramref name="announced"/>, the bytes of each INT96 counted. The result takes the
    /// buffers it keeps and lets the others go; a refusal leaves <paramref name="array"/> whole.
    /// </summary>
    /// <exception cref="ArrowValueException">A moment is finer than the microsecond, or past what it counts.</exception>
    public static IArrowArray Read(IArrowArray array, Field announced)
    {
        var replaced = new List<ArrowBuffer>();
        var read = ArrowArrayFactory.BuildArray(ArrowRetype.Retyped(array.Data, announced.DataType, (cells, type) =>
        {
            if (cells.DataType is not FixedSizeBinaryType || type is not TimestampType) return cells.Buffers;
            replaced.Add(cells.Buffers[1]);
            return [cells.Buffers[0], Counted(cells, announced.Name, type)];
        }));
        foreach (var buffer in replaced) buffer.Dispose();
        return read;
    }

    private static ArrowBuffer Counted(ArrayData cells, string column, IArrowType type)
    {
        var bytes = cells.Buffers[1].Span;
        var validity = cells.Buffers[0].Span;
        var counts = new byte[(cells.Offset + cells.Length) * sizeof(long)];
        var micros = MemoryMarshal.Cast<byte, long>(counts.AsSpan());
        for (var row = cells.Offset; row < micros.Length; row++)
        {
            if (!validity.IsEmpty && !BitUtility.GetBit(validity, row)) continue;
            var cell = bytes.Slice(row * Width, Width);
            var nanoseconds = BinaryPrimitives.ReadInt64LittleEndian(cell);
            var days = BinaryPrimitives.ReadInt32LittleEndian(cell[sizeof(long)..]) - EpochDay;
            if (nanoseconds % 1_000 != 0) throw new ArrowValueException(column, type, Finer);
            try { micros[row] = checked(days * MicrosecondsPerDay + nanoseconds / 1_000); }
            catch (OverflowException) { throw new ArrowValueException(column, type, nameof(OverflowException)); }
        }
        return new ArrowBuffer(counts);
    }
}
