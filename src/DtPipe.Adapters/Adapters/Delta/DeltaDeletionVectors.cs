using System.Buffers.Binary;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// Loads the rows a deletion vector descriptor removes: inline in the log (<c>i</c>, Z85 text), in a file named by a
/// UUID relative to the table (<c>u</c>), or in a file by path (<c>p</c>). A file's data is checked against its declared
/// size and its CRC-32, and the rows counted against the descriptor's cardinality, so a damaged vector stops the read
/// rather than return rows the table removed.
/// </summary>
internal static class DeltaDeletionVectors
{
    private const string Z85Alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    private const int UuidTextLength = 20;

    private static readonly int[] Z85Index = BuildZ85Index();
    private static readonly uint[] Crc32Table = BuildCrcTable();

    /// <exception cref="NotSupportedException">The descriptor's storage type is not one the protocol defines, or names a file outside the table.</exception>
    /// <exception cref="InvalidDataException">The vector is damaged: its size, checksum, cardinality or bitmap does not hold.</exception>
    public static async Task<DeltaDeletedRows> LoadAsync(IDeltaStore store, DeltaDeletionVector vector, string dataFile, CancellationToken ct)
    {
        byte[] bitmap;
        string source;
        switch (vector.StorageType)
        {
            case "i":
                source = "its inline deletion vector";
                bitmap = DecodeZ85(vector.PathOrInlineDv, vector.SizeInBytes, source);
                break;

            case "u":
            case "p":
                var key = vector.StorageType == "u" ? RelativeKey(vector.PathOrInlineDv) : AbsoluteKey(store, vector.PathOrInlineDv);
                source = $"the deletion vector file '{key}'";
                bitmap = await ReadFileAsync(store, key, vector, source, ct).ConfigureAwait(false);
                break;

            default:
                throw new NotSupportedException(
                    $"The data file '{dataFile}' of the Delta table at '{store.Location}' has a deletion vector of storage type '{vector.StorageType}', which the protocol does not define.");
        }

        try
        {
            var rows = DeltaDeletedRows.Parse(bitmap);
            if (rows.Cardinality != vector.Cardinality)
                throw new InvalidDataException($"it holds {rows.Cardinality} rows, where the log declares {vector.Cardinality}");
            return rows;
        }
        catch (InvalidDataException ex)
        {
            throw new InvalidDataException($"The deletion vector of the data file '{dataFile}' of the Delta table at '{store.Location}' is damaged ({source}): {ex.Message}.");
        }
    }

    /// <summary>The key of a relative deletion vector file: <c>&lt;random prefix&gt;/deletion_vector_&lt;uuid&gt;.bin</c>.</summary>
    internal static string RelativeKey(string pathOrInlineDv)
    {
        if (pathOrInlineDv.Length < UuidTextLength)
            throw new InvalidDataException($"The relative deletion vector '{pathOrInlineDv}' is shorter than the {UuidTextLength} characters of a UUID.");

        var prefix = pathOrInlineDv[..^UuidTextLength];
        var uuid = Convert.ToHexString(DecodeZ85(pathOrInlineDv[^UuidTextLength..], 16, "a deletion vector name")).ToLowerInvariant();
        var name = $"deletion_vector_{uuid[..8]}-{uuid[8..12]}-{uuid[12..16]}-{uuid[16..20]}-{uuid[20..]}.bin";
        return prefix.Length == 0 ? name : $"{prefix}/{name}";
    }

    /// <summary>
    /// A deletion vector file named by an absolute path: read when the path lies under the table's location as the
    /// store spells it (a local directory, or the URI the table was given), refused otherwise.
    /// </summary>
    private static string AbsoluteKey(IDeltaStore store, string path)
    {
        var target = Absolute(Uri.UnescapeDataString(path));
        var root = Absolute(store.Location).TrimEnd('/') + "/";
        if (target.StartsWith(root, StringComparison.Ordinal))
        {
            var key = target[root.Length..];
            if (key.Length > 0 && !key.Split('/').Any(segment => segment is "" or "." or ".."))
                return key;
        }

        throw new NotSupportedException(
            $"The Delta table at '{store.Location}' names a deletion vector file by a path outside the table, which dtpipe does not read: '{path}'.");
    }

    /// <summary>A location with <c>/</c> separators: a local one made absolute, a <c>file:</c> URI as its path.</summary>
    private static string Absolute(string location)
    {
        if (location.StartsWith("file:", StringComparison.OrdinalIgnoreCase) && Uri.TryCreate(location, UriKind.Absolute, out var uri))
            location = uri.LocalPath;
        else if (DeltaFilePath.IsAbsolute(location) && !Path.IsPathRooted(location))
            return location;
        return Path.GetFullPath(location).Replace('\\', '/');
    }

    private static async Task<byte[]> ReadFileAsync(IDeltaStore store, string key, DeltaDeletionVector vector, string source, CancellationToken ct)
    {
        await using var stream = await store.OpenRead(key).OpenReadAsync(ct).ConfigureAwait(false);
        var offset = vector.Offset ?? 0;
        var header = new byte[4];

        var version = new byte[1];
        await stream.ReadExactlyAsync(version, ct).ConfigureAwait(false);
        if (version[0] != 1)
            throw new InvalidDataException($"The deletion vector file '{key}' of the Delta table at '{store.Location}' has format version {version[0]}, where dtpipe reads 1.");

        // A store hands back seekable streams.
        stream.Seek(offset, SeekOrigin.Begin);
        await stream.ReadExactlyAsync(header, ct).ConfigureAwait(false);
        var size = BinaryPrimitives.ReadInt32BigEndian(header);
        if (size != vector.SizeInBytes)
            throw new InvalidDataException($"The deletion vector file '{key}' of the Delta table at '{store.Location}' holds {size} bytes at offset {offset}, where the log declares {vector.SizeInBytes}.");

        var data = new byte[size];
        await stream.ReadExactlyAsync(data, ct).ConfigureAwait(false);
        await stream.ReadExactlyAsync(header, ct).ConfigureAwait(false);
        var declared = BinaryPrimitives.ReadUInt32BigEndian(header);
        if (Crc32(data) != declared)
            throw new InvalidDataException($"The deletion vector file '{key}' of the Delta table at '{store.Location}' fails its checksum ({source}).");
        return data;
    }

    /// <summary>Z85 text to bytes: five characters make four bytes, big endian; the text is cut to <paramref name="length"/> bytes.</summary>
    internal static byte[] DecodeZ85(string text, int length, string what)
    {
        if (text.Length % 5 != 0 || text.Length / 5 * 4 < length)
            throw new InvalidDataException($"{what} is not Z85 text of {length} bytes.");

        var bytes = new byte[text.Length / 5 * 4];
        for (var group = 0; group < text.Length / 5; group++)
        {
            ulong value = 0;
            for (var i = 0; i < 5; i++)
            {
                var c = text[group * 5 + i];
                var index = c < Z85Index.Length ? Z85Index[c] : -1;
                if (index < 0) throw new InvalidDataException($"{what} holds a character Z85 does not use.");
                value = value * 85 + (ulong)index;
            }
            if (value > uint.MaxValue) throw new InvalidDataException($"{what} is not Z85 text.");
            BinaryPrimitives.WriteUInt32BigEndian(bytes.AsSpan(group * 4), (uint)value);
        }
        return bytes.AsSpan(0, length).ToArray();
    }

    internal static uint Crc32(ReadOnlySpan<byte> data)
    {
        var crc = 0xFFFFFFFFu;
        foreach (var b in data)
            crc = Crc32Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
        return ~crc;
    }

    private static int[] BuildZ85Index()
    {
        var index = new int[128];
        Array.Fill(index, -1);
        for (var i = 0; i < Z85Alphabet.Length; i++) index[Z85Alphabet[i]] = i;
        return index;
    }

    private static uint[] BuildCrcTable()
    {
        var table = new uint[256];
        for (uint n = 0; n < 256; n++)
        {
            var c = n;
            for (var k = 0; k < 8; k++) c = (c & 1) != 0 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            table[n] = c;
        }
        return table;
    }
}
