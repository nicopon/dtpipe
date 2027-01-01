using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Numerics;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>
/// Decodes the payload of the canonical <c>arrow.opaque</c> extension type, which a producer
/// uses for a type Arrow has no form for. Its metadata names the vendor and the type
/// (<c>{"type_name":"hugeint","vendor_name":"DuckDB"}</c>), so the payload is self-describing and
/// one table covers every vendor rather than one branch per type.
/// </summary>
/// <remarks>
/// Every layout here was read off real values before being written: an opaque payload has no
/// specification to consult, and a decode guessed from a type name produces plausible wrong
/// numbers rather than an error. A vendor/type pair absent from the table keeps its raw bytes.
/// </remarks>
public static class ArrowOpaqueCodec
{
    /// <summary>The vendor and type name an <c>arrow.opaque</c> field gives a signed 128-bit integer.</summary>
    public const string HugeIntMetadata = "{\"type_name\":\"hugeint\",\"vendor_name\":\"DuckDB\"}";

    /// <summary>The vendor and type name an <c>arrow.opaque</c> field gives an unsigned 128-bit integer.</summary>
    public const string UHugeIntMetadata = "{\"type_name\":\"uhugeint\",\"vendor_name\":\"DuckDB\"}";

    /// <summary>Decodes one opaque payload, or returns null when the payload does not have the layout of its type.</summary>
    internal delegate object? Decoder(ReadOnlySpan<byte> payload);

    // What each type of DuckDB decodes to, and how.
    private static readonly Dictionary<string, (Type Clr, Decoder Decode)> DuckDb = new(StringComparer.OrdinalIgnoreCase)
    {
        ["hugeint"] = (typeof(Int128), static payload => payload.Length == 16 ? BinaryPrimitives.ReadInt128LittleEndian(payload) : null),
        ["uhugeint"] = (typeof(UInt128), static payload => payload.Length == 16 ? BinaryPrimitives.ReadUInt128LittleEndian(payload) : null),
        ["time_tz"] = (typeof(string), DecodeTimeTz),
        ["bit"] = (typeof(string), DecodeBit),
        ["bignum"] = (typeof(string), DecodeBignum),
    };

    private static (Type Clr, Decoder Decode)? Row(string vendorName, string typeName)
        => string.Equals(vendorName, "DuckDB", StringComparison.OrdinalIgnoreCase) && DuckDb.TryGetValue(typeName, out var row) ? row : null;

    /// <summary>
    /// The decoder of a vendor/type pair, or null when the pair is unknown. A reader that decodes a
    /// column resolves it once and calls it per cell, so no cell pays the vendor and type lookup.
    /// </summary>
    internal static Decoder? Resolve(string vendorName, string typeName) => Row(vendorName, typeName)?.Decode;

    /// <summary>
    /// Decodes an opaque payload into the value it holds, or null when the pair is unknown.
    /// </summary>
    /// <remarks>
    /// A 128-bit integer decodes to <see cref="Int128"/> or <see cref="UInt128"/>, so a writer sees an
    /// integer and writes it as one or refuses it; never a number spelled as text. The other pairs
    /// have no CLR type and decode to the text DuckDB itself prints for the value (<c>CAST(v AS VARCHAR)</c>),
    /// so a column reads as it does in DuckDB. This resolves the pair on every call: a reader of a
    /// whole column resolves it once (<see cref="ArrowTypeMap.CompileValueReader"/>).
    /// </remarks>
    public static object? TryDecode(string vendorName, string typeName, ReadOnlySpan<byte> payload)
        => Resolve(vendorName, typeName)?.Invoke(payload);

    /// <summary>The CLR type a vendor/type pair decodes to, or null when it has none; used to type the column.</summary>
    public static Type? DecodedType(string vendorName, string typeName) => Row(vendorName, typeName)?.Clr;

    /// <summary>The 16-byte payload of a 128-bit integer, little-endian as DuckDB stores it.</summary>
    public static byte[] Encode(Int128 value)
    {
        var bytes = new byte[16];
        BinaryPrimitives.WriteInt128LittleEndian(bytes, value);
        return bytes;
    }

    /// <inheritdoc cref="Encode(Int128)"/>
    public static byte[] Encode(UInt128 value)
    {
        var bytes = new byte[16];
        BinaryPrimitives.WriteUInt128LittleEndian(bytes, value);
        return bytes;
    }

    // 64 bits little-endian: microseconds since midnight in the upper 40, and an offset in the
    // low 24 stored as (MaxOffsetSeconds - actual), so a larger stored value is a westward zone.
    private const int MaxOffsetSeconds = 57599; // ±15:59:59, the range DuckDB accepts
    private const long MicrosPerSecond = 1_000_000;

    // DuckDB's text: HH:MM:SS, then the fraction without trailing zeros when there is one, then the
    // offset as +HH, with :MM when it has minutes or seconds and :SS when it has seconds. A time of
    // 24:00:00 keeps its hour.
    private static string? DecodeTimeTz(ReadOnlySpan<byte> payload)
    {
        if (payload.Length != 8) return null;

        var raw = BitConverter.ToUInt64(payload);
        var micros = (long)(raw >> 24);
        var offsetSeconds = MaxOffsetSeconds - (int)(raw & 0xFFFFFF);

        var seconds = micros / MicrosPerSecond;
        var fraction = micros % MicrosPerSecond;

        var text = new StringBuilder(32);
        text.Append(CultureInfo.InvariantCulture, $"{seconds / 3600:D2}:{seconds / 60 % 60:D2}:{seconds % 60:D2}");
        if (fraction != 0)
            text.Append('.').Append(fraction.ToString("D6", CultureInfo.InvariantCulture).TrimEnd('0'));

        var abs = Math.Abs(offsetSeconds);
        text.Append(offsetSeconds < 0 ? '-' : '+').Append(CultureInfo.InvariantCulture, $"{abs / 3600:D2}");
        if (abs % 3600 != 0)
        {
            text.Append(CultureInfo.InvariantCulture, $":{abs / 60 % 60:D2}");
            if (abs % 60 != 0)
                text.Append(CultureInfo.InvariantCulture, $":{abs % 60:D2}");
        }

        return text.ToString();
    }

    // First byte is the count of padding bits; the bit string is the trailing
    // (8 * dataLength - padding) bits of the remaining bytes, most significant first.
    private static string? DecodeBit(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 1) return null;

        int padding = payload[0];
        var data = payload[1..];
        var bitCount = data.Length * 8 - padding;
        if (bitCount < 0) return null;

        var chars = new char[bitCount];
        for (var i = 0; i < bitCount; i++)
        {
            var bit = i + padding;
            chars[i] = (data[bit / 8] & (1 << (7 - bit % 8))) != 0 ? '1' : '0';
        }
        return new string(chars);
    }

    // Three header bytes then a big-endian magnitude. The top bit of the first byte is the sign
    // (set = positive) and the remaining 23 header bits hold the magnitude length; a negative
    // value stores every byte, header included, bitwise complemented.
    private static string? DecodeBignum(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < 3) return null;

        var positive = (payload[0] & 0x80) != 0;

        Span<byte> bytes = payload.Length <= 256 ? stackalloc byte[payload.Length] : new byte[payload.Length];
        for (var i = 0; i < payload.Length; i++)
            bytes[i] = positive ? payload[i] : (byte)~payload[i];

        var length = ((bytes[0] & 0x7F) << 16) | (bytes[1] << 8) | bytes[2];
        if (length < 0 || 3 + length > bytes.Length) return null;

        var magnitude = new BigInteger(bytes.Slice(3, length), isUnsigned: true, isBigEndian: true);
        return (positive ? magnitude : -magnitude).ToString(CultureInfo.InvariantCulture);
    }
}
