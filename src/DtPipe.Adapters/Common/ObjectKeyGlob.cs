using System;
using System.Text;
using System.Text.RegularExpressions;

namespace DtPipe.Adapters.Common;

/// <summary>
/// A glob over object-storage keys: <c>*</c> matches any characters except <c>/</c>, <c>**</c>
/// matches any characters, <c>?</c> matches one character except <c>/</c>.
/// </summary>
/// <remarks>
/// The expression is built once per pattern, so matching a listing of many keys does not rebuild
/// it per key. <see cref="Prefix"/> is what a listing can be narrowed to server-side.
/// </remarks>
public sealed class ObjectKeyGlob
{
    private static readonly char[] Wildcards = ['*', '?'];

    private readonly Regex _regex;

    public ObjectKeyGlob(string pattern)
    {
        Pattern = pattern;
        var idx = pattern.IndexOfAny(Wildcards);
        Prefix = idx < 0 ? pattern : pattern[..idx];
        _regex = new Regex(ToRegex(pattern), RegexOptions.CultureInvariant | RegexOptions.Compiled);
    }

    public string Pattern { get; }

    /// <summary>Literal part of the pattern before the first wildcard; the whole pattern when it has none.</summary>
    public string Prefix { get; }

    /// <summary>Whether <paramref name="key"/> contains <c>*</c> or <c>?</c>.</summary>
    public static bool HasWildcard(string key) => key.IndexOfAny(Wildcards) >= 0;

    public bool IsMatch(string key) => _regex.IsMatch(key);

    private static string ToRegex(string pattern)
    {
        var sb = new StringBuilder("^");
        for (var i = 0; i < pattern.Length; i++)
        {
            var c = pattern[i];
            if (c == '*')
            {
                if (i + 1 < pattern.Length && pattern[i + 1] == '*')
                {
                    sb.Append(".*");
                    i++;
                }
                else
                {
                    sb.Append("[^/]*");
                }
            }
            else if (c == '?')
            {
                sb.Append("[^/]");
            }
            else
            {
                sb.Append(Regex.Escape(c.ToString()));
            }
        }
        sb.Append('$');
        return sb.ToString();
    }
}
