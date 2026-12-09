using System;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>
/// Byte order for a UUID as RFC 4122 defines it: all fields big-endian.
/// <para>
/// .NET stores the first three components of a <see cref="Guid"/> little-endian, so any format
/// specifying RFC 4122 layout reads and writes it with <c>bigEndian: true</c>. Arrow's canonical UUID
/// (<c>FixedSizeBinary(16)</c> + <c>ARROW:extension:name = arrow.uuid</c>) is one such format —
/// <see cref="ArrowTypeMap.ToArrowUuidBytes"/> is its spelling of these methods — and a database
/// <c>BINARY(16)</c> column is another, on a path that never touches Arrow.
/// </para>
/// </summary>
public static class Rfc4122Guid
{
    /// <summary>Converts a .NET <see cref="Guid"/> to RFC 4122 big-endian bytes.</summary>
    public static byte[] ToBigEndianBytes(Guid guid)
    {
        var bytes = new byte[16];
        guid.TryWriteBytes(bytes, bigEndian: true, out _);
        return bytes;
    }

    /// <summary>Converts RFC 4122 big-endian bytes back to a .NET <see cref="Guid"/>.</summary>
    public static Guid FromBigEndianBytes(ReadOnlySpan<byte> b) => new(b, bigEndian: true);
}
