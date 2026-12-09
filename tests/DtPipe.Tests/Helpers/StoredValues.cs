using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;

namespace DtPipe.Tests.Helpers;

/// <summary>
/// Columns whose values no CLR value carries, a timestamp's nanoseconds and a decimal past
/// <see cref="decimal"/>, and the bytes a row stores. A step that gathers rows is compared on those
/// bytes against the source: a reading would truncate or overflow on its own.
/// </summary>
internal static class StoredValues
{
    public static readonly TimestampType Nanoseconds = new(TimeUnit.Nanosecond, (string?)null);
    public static readonly Decimal128Type Decimal38 = new(38, 0);
    public static readonly Decimal256Type Decimal76 = new(76, 0);

    /// <summary>The types <see cref="Column"/> fills, by name, for a theory.</summary>
    public static IArrowType Named(string name) => name switch
    {
        "timestamp[ns]" => Nanoseconds,
        "decimal128(38,0)" => Decimal38,
        "decimal256(76,0)" => Decimal76,
        _ => throw new ArgumentOutOfRangeException(nameof(name), name, null),
    };

    /// <summary>
    /// <paramref name="length"/> rows of <paramref name="type"/>, every third one null: a timestamp with
    /// digits below 100 ns, or a decimal of 38 or 71 digits, negative on odd rows.
    /// </summary>
    public static IArrowArray Column(IArrowType type, int length, MemoryAllocator? pool = null)
    {
        int width = Width(type);
        var values = new byte[length * width];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int row = 0; row < length; row++)
        {
            bool isNull = row % 3 == 2;
            validity.Append(!isNull);
            if (isNull)
            {
                nulls++;
                continue;
            }
            BigInteger value = type switch
            {
                TimestampType => 1704164645123456789L + row,
                Decimal128Type => BigInteger.Parse("12345678901234567890123456789012345678") - row,
                _ => BigInteger.Pow(10, 70) + row,
            };
            if (type is not TimestampType && row % 2 == 1) value = -value;
            Write(value, values.AsSpan(row * width, width));
        }

        var data = new ArrayData(type, length, nulls, 0,
            [validity.Build(pool), new ArrowBuffer.Builder<byte>(values.Length).Append(values).Build(pool)]);
        return ArrowArrayFactory.BuildArray(data);
    }

    /// <summary>The bytes row <paramref name="row"/> stores, in hex, or <c>null</c> for a null row.</summary>
    public static string Stored(IArrowArray array, int row)
    {
        if (array.IsNull(row)) return "null";
        int width = Width(array.Data.DataType);
        return Convert.ToHexString(array.Data.Buffers[1].Span.Slice((array.Data.Offset + row) * width, width));
    }

    private static int Width(IArrowType type) => type switch
    {
        FixedSizeBinaryType b => b.ByteWidth,
        FixedWidthType f => f.BitWidth / 8,
        _ => throw new ArgumentOutOfRangeException(nameof(type), type.Name, "not a fixed-width type"),
    };

    // Little-endian two's complement, sign-extended to the slot.
    private static void Write(BigInteger value, Span<byte> slot)
    {
        slot.Fill(value.Sign < 0 ? (byte)0xFF : (byte)0);
        value.ToByteArray().AsSpan().CopyTo(slot);
    }
}
