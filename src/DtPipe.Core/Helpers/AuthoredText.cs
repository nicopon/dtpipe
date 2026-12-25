using System.Text;
using System.Text.Unicode;

namespace DtPipe.Core.Helpers;

/// <summary>
/// A file a person writes holds bytes that are not text. An <see cref="IOException"/>, so whoever handles a file it cannot
/// read handles this one alike.
/// </summary>
public sealed class UndecodableFileException(string message) : IOException(message);

/// <summary>
/// How a file a person writes is read: a job, an <c>@file</c>, the values of <c>--params</c>. Its text is UTF-8, or what its
/// byte order mark says; no option names another encoding, so bytes that are not UTF-8 are refused by the file and the
/// line. A framework read left to its default hands on U+FFFD instead, and the filter that holds it finds no row.
/// </summary>
public static class AuthoredText
{
    public static string Read(string path) => Decode(File.ReadAllBytes(path), path);

    public static async Task<string> ReadAsync(string path, CancellationToken ct = default) =>
        Decode(await File.ReadAllBytesAsync(path, ct), path);

    public static string Decode(byte[] bytes, string name)
    {
        using var reader = new StreamReader(new MemoryStream(bytes));
        var text = reader.ReadToEnd();
        if (reader.CurrentEncoding is not UTF8Encoding || Utf8.IsValid(bytes)) return text;

        // No character of UTF-8 holds the byte of a line feed: the line at fault is the first that is not valid by itself.
        var line = 1;
        foreach (var range in bytes.AsSpan().Split((byte)'\n'))
        {
            if (!Utf8.IsValid(bytes.AsSpan(range))) break;
            line++;
        }
        throw new UndecodableFileException($"Line {line} of {name} holds bytes that are not text in UTF-8. Save the file in UTF-8.");
    }
}
