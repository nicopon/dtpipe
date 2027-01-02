using DtPipe.Core.Abstractions;
using DtPipe.Shared;
using System.Text;
using System.Text.RegularExpressions;

namespace DtPipe.Core.Security;

/// <summary>
/// Removes credentials from strings before they are displayed, logged or handed to a model.
///
/// <para>
/// Two entry points, and the difference between them is how much structure the caller knows.
/// <see cref="Redact"/> receives a connection string — a grammar it can parse — so it shows only
/// keys it recognises as harmless and masks everything else. <see cref="Sanitize"/> receives text
/// with no grammar at all (a driver's exception message, a YAML excerpt, a tool argument), so it
/// can only scan for keys that look sensitive. A scan is best-effort by construction: prefer
/// <see cref="Redact"/> wherever the value is known to be a connection string.
/// </para>
///
/// <para>Which keys name a credential, and which shapes are one, is <see cref="SecretText"/>'s to say, for both.</para>
/// </summary>
public static class ConnectionStringSanitizer
{
    /// <summary>An ADO.NET key, once any selector in front of it has been stepped over.</summary>
    private static readonly Regex AdoKeyRegex = new(
        @"^[A-Za-z0-9_.\- ]+$",
        RegexOptions.Compiled);

    /// <summary>
    /// Redacts a connection string: every <c>key=value</c> pair whose key is not known harmless is
    /// masked. Fail-closed — an unrecognised key is masked rather than shown.
    /// </summary>
    public static string Redact(string? input)
    {
        if (string.IsNullOrWhiteSpace(input)) return string.Empty;
        if (SecretText.IsKeyringReference(input)) return input;

        var text = MaskShapes(input);

        var sb = new StringBuilder(text.Length);
        var segments = text.Split(';');
        for (var i = 0; i < segments.Length; i++)
        {
            if (i > 0) sb.Append(';');
            sb.Append(RedactSegment(segments[i]));
        }
        return sb.ToString();
    }

    /// <summary>
    /// Returns a safe version of free text — a driver's message, a YAML excerpt, a tool argument —
    /// by masking the value of any key that looks sensitive. Best-effort: a credential under a key
    /// this does not recognise survives. Use <see cref="Redact"/> for a connection string.
    /// </summary>
    public static string Sanitize(string? input)
    {
        if (string.IsNullOrWhiteSpace(input)) return string.Empty;
        if (SecretText.IsKeyringReference(input)) return input;

        return MaskShapes(SecretText.KeyValue.Replace(
            input,
            m => SecretText.NamesCredential(m.Groups["key"].Value) ? m.Groups["key"].Value + "***" : m.Value));
    }

    /// <summary>
    /// Whether the text spells a credential out instead of pointing at one. Same vocabulary as
    /// <see cref="Sanitize"/> — a key that looks sensitive, holding a value that is not an
    /// indirection — asked as a question rather than applied as a mask, so the two cannot disagree
    /// about one key.
    ///
    /// <para>
    /// It answers about the text <b>as written</b>. A caller that has already interpolated its
    /// <c>${{…}}</c> tokens has no references left for this to recognise, and every value looks
    /// literal; a caller classifies the verbatim job (<c>JobCutter.Inspect</c>), not the one it ran.
    /// </para>
    /// </summary>
    public static bool CarriesLiteralSecret(string? input) => SecretText.CarriesLiteral(input);

    /// <summary>Masks what is a credential by its shape alone, under any key or none.</summary>
    private static string MaskShapes(string text) =>
        SecretText.IdentityKey.Replace(SecretText.UriCredentials.Replace(text, "${prefix}***${suffix}"), "${prefix}***");

    /// <summary>Masks one <c>;</c>-delimited segment, leaving anything that is not a pair alone.</summary>
    private static string RedactSegment(string segment)
    {
        var equals = segment.IndexOf('=');
        if (equals < 0) return segment;

        // A selector in front of the first key must not hide it: without stepping over it,
        // "sqlserver:Password=p" reads as the key "sqlserver:Password", which no rule matches.
        // The grammar — including the (?!//) that keeps a remote URI from reading as a prefix —
        // stays ComponentSelector's. Only the key is read from behind it; the segment is
        // rebuilt from the original text, so the prefix survives verbatim.
        var left = segment.Substring(0, equals);
        var key = ComponentSelector.SkipSelector(left);
        if (!AdoKeyRegex.IsMatch(key)) return segment;

        return SecretText.IsSafeKey(key)
            ? segment
            : segment.Substring(0, equals + 1) + "***";
    }
}
