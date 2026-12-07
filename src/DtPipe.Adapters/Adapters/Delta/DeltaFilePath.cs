using System.Text.RegularExpressions;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// The path an <c>add</c>, a <c>remove</c> or a <c>cdc</c> names: a URI (RFC 2396), relative to the table's root or
/// absolute. It is decoded once to give the file's name: a partition directory that holds a <c>%</c> appears encoded
/// again in the log (<c>region=a%2520b</c> for the directory <c>region=a%20b</c>), and a second decoding names a file
/// that is not there.
/// </summary>
internal static partial class DeltaFilePath
{
    /// <summary>True when the path carries a scheme (<c>file:</c>, <c>abfss:</c>, <c>s3:</c>).</summary>
    public static bool IsAbsolute(string path) => Scheme().IsMatch(path);

    /// <summary>The store key of a relative path, or null for an absolute one, which a store resolves itself.</summary>
    public static string? RelativeKey(string path) => IsAbsolute(path) ? null : Uri.UnescapeDataString(path);

    [GeneratedRegex(@"^[A-Za-z][A-Za-z0-9+.\-]*:", RegexOptions.CultureInvariant)]
    private static partial Regex Scheme();
}
