using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using DtPipe.Core.Security;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// A parsed Azure Blob Storage location (<c>azure://</c>, <c>az://</c>, or <c>abfss://</c>).
/// Keeps <c>abfss://filesystem@host/key</c> authority parsing and <c>dfs</c>→<c>blob</c>
/// endpoint translation isolated from DuckDB's <see cref="Common.ObjectUri"/>.
/// </summary>
public sealed class AzureBlobUri
{
    private static readonly char[] GlobWildcards = ['*', '?'];

    public static readonly IReadOnlySet<string> SupportedSchemes =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "azure", "az", "abfss" };

    /// <summary>Scheme as typed by the caller (<c>azure</c>, <c>az</c>, or <c>abfss</c>).</summary>
    public required string Scheme { get; init; }

    /// <summary>Container or filesystem name.</summary>
    public required string Container { get; init; }

    /// <summary>Authority host for <c>abfss://filesystem@host/key</c>; null for <c>azure://</c> / <c>az://</c>.</summary>
    public string? Host { get; init; }

    /// <summary>Blob key or glob pattern after the container, without a leading slash.</summary>
    public required string Key { get; init; }

    /// <summary>Lower-case extension of the last key segment, including the leading dot (empty when absent).</summary>
    public required string Extension { get; init; }

    /// <summary>Whether <see cref="Key"/> contains <c>*</c> or <c>?</c> glob wildcards.</summary>
    public bool HasGlob => Key.IndexOfAny(GlobWildcards) >= 0;

    /// <summary>Human-readable URI preserving the host for <c>abfss://</c> locations.</summary>
    public string DisplayUri => Host is null
        ? $"{Scheme.ToLowerInvariant()}://{Container}/{Key}"
        : $"{Scheme.ToLowerInvariant()}://{Container}@{Host}/{Key}";

    /// <summary>
    /// Returns the Blob service URI derived from <see cref="Host"/> when the scheme carries an
    /// ABFS host, or null otherwise.
    /// </summary>
    public Uri? ResolveServiceEndpoint()
        => Host is null ? null : TranslateDfsHostToBlobServiceUri(Host);

    public static Uri TranslateDfsHostToBlobServiceUri(string host)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new InvalidOperationException("Cannot translate an empty abfss:// host to a Blob endpoint.");
        }

        var labels = host.Trim().Split('.');
        var dfsIndex = Array.FindIndex(labels, l => l.Equals("dfs", StringComparison.OrdinalIgnoreCase));
        if (dfsIndex < 0)
        {
            throw new InvalidOperationException(
                $"Cannot translate abfss:// host '{host}' to a Blob endpoint: the host must contain a 'dfs' label (for example '<account>.dfs.core.windows.net').");
        }

        labels[dfsIndex] = "blob";
        return new Uri($"https://{string.Join('.', labels)}");
    }

    /// <summary>Literal key prefix before the first wildcard character.</summary>
    public string GlobPrefix()
    {
        var idx = Key.IndexOfAny(GlobWildcards);
        return idx < 0 ? Key : Key[..idx];
    }

    /// <summary>Matches a concrete blob name against a glob pattern (<c>*</c>, <c>**</c>, <c>?</c>).</summary>
    public static bool MatchesGlob(string blobName, string pattern)
    {
        var regexPattern = ConvertGlobToRegex(pattern);
        return Regex.IsMatch(blobName, regexPattern, RegexOptions.CultureInvariant);
    }

    private static string ConvertGlobToRegex(string pattern)
    {
        var sb = new System.Text.StringBuilder("^");
        for (int i = 0; i < pattern.Length; i++)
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

    public static bool TryParse(string connectionString, out AzureBlobUri? uri)
    {
        uri = null;
        if (string.IsNullOrWhiteSpace(connectionString)) return false;

        var schemeEnd = connectionString.IndexOf("://", StringComparison.Ordinal);
        if (schemeEnd <= 0) return false;

        var scheme = connectionString[..schemeEnd];
        if (!SupportedSchemes.Contains(scheme)) return false;

        var remainder = connectionString[(schemeEnd + 3)..];
        var slash = remainder.IndexOf('/');
        if (slash <= 0 || slash == remainder.Length - 1) return false;

        string container;
        string? host = null;
        if (scheme.Equals("abfss", StringComparison.OrdinalIgnoreCase))
        {
            var authority = remainder[..slash];
            var at = authority.IndexOf('@');
            if (at <= 0 || at == authority.Length - 1 || authority.IndexOf('@', at + 1) >= 0) return false;
            container = authority[..at];
            host = authority[(at + 1)..];
            if (container.Any(char.IsWhiteSpace) || host.Any(char.IsWhiteSpace)) return false;
        }
        else
        {
            container = remainder[..slash];
            if (container.Any(char.IsWhiteSpace)) return false;
        }

        var key = remainder[(slash + 1)..];
        var lastSegment = key[(key.LastIndexOf('/') + 1)..];
        var dot = lastSegment.LastIndexOf('.');
        var extension = dot >= 0 ? lastSegment[dot..].ToLowerInvariant() : string.Empty;

        uri = new AzureBlobUri
        {
            Scheme = scheme,
            Container = container,
            Host = host,
            Key = key,
            Extension = extension,
        };
        return true;
    }

    public static AzureBlobUri Parse(string connectionString)
    {
        if (!TryParse(connectionString, out var uri) || uri is null)
        {
            throw new InvalidOperationException(
                $"'{ConnectionStringSanitizer.Redact(connectionString)}' is not a valid Azure Blob location. " +
                "Expected azure://<container>/<key>, az://<container>/<key>, or abfss://<filesystem>@<host>/<key>.");
        }
        return uri;
    }
}
