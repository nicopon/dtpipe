using System;
using System.Collections.Generic;
using System.Linq;
using DtPipe.Adapters.Common;
using DtPipe.Core.Security;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// A parsed Azure Blob Storage location (<c>azure://</c>, <c>az://</c>, or <c>abfss://</c>).
/// Parses <c>abfss://filesystem@host/key</c> authority and translates the last <c>dfs</c> label of the
/// host to <c>blob</c> for the Blob service endpoint.
/// </summary>
internal sealed class AzureBlobUri
{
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
    public bool HasGlob => ObjectKeyGlob.HasWildcard(Key);

    /// <summary>Human-readable URI preserving the host for <c>abfss://</c> locations.</summary>
    public string DisplayUri => Host is null
        ? $"{Scheme.ToLowerInvariant()}://{Container}/{Key}"
        : $"{Scheme.ToLowerInvariant()}://{Container}@{Host}/{Key}";

    /// <summary>The same location with another blob key; the extension follows the new key.</summary>
    public AzureBlobUri WithKey(string key) => new()
    {
        Scheme = Scheme,
        Container = Container,
        Host = Host,
        Key = key,
        Extension = ObjectFormats.ExtensionOf(key),
    };

    /// <summary>
    /// Returns the Blob service URI derived from <see cref="Host"/> when the scheme carries an
    /// ABFS host, or null otherwise.
    /// </summary>
    public Uri? ResolveServiceEndpoint()
        => Host is null ? null : TranslateDfsHostToBlobServiceUri(Host);

    // The public cloud, its accounts under a DNS zone, the clouds of the US government and of China, and OneLake.
    private static readonly string[] StorageDomains =
        [".dfs.core.windows.net", ".dfs.storage.azure.net", ".dfs.core.usgovcloudapi.net", ".dfs.core.chinacloudapi.cn", ".dfs.fabric.microsoft.com"];

    /// <summary>Whether Azure itself answers for <paramref name="host"/>, the host of an <c>abfss://</c> location.</summary>
    public static bool IsServedByAzure(string host)
        => StorageDomains.Any(domain => host.EndsWith(domain, StringComparison.OrdinalIgnoreCase));

    public static Uri TranslateDfsHostToBlobServiceUri(string host)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new InvalidOperationException("Cannot translate an empty abfss:// host to a Blob endpoint.");
        }

        var labels = host.Trim().Split('.');
        var dfsIndex = Array.FindLastIndex(labels, l => l.Equals("dfs", StringComparison.OrdinalIgnoreCase));
        if (dfsIndex < 0)
        {
            throw new InvalidOperationException(
                $"Cannot translate abfss:// host '{host}' to a Blob endpoint: the host must contain a 'dfs' label (for example '<account>.dfs.core.windows.net').");
        }

        labels[dfsIndex] = "blob";
        return new Uri($"https://{string.Join('.', labels)}");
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
        uri = new AzureBlobUri
        {
            Scheme = scheme,
            Container = container,
            Host = host,
            Key = key,
            Extension = ObjectFormats.ExtensionOf(key),
        };
        return true;
    }

    /// <summary>
    /// The location, or a refusal. A container holding ':' or '@', such as <c>key:secret@name</c>, carries
    /// credentials rather than a name: it is refused here rather than read, and never printed, since no
    /// pattern masks every shape of it.
    /// </summary>
    public static AzureBlobUri Parse(string connectionString)
    {
        if (!TryParse(connectionString, out var uri) || uri is null)
        {
            throw new InvalidOperationException(
                $"'{ConnectionStringSanitizer.Redact(connectionString)}' is not a valid Azure Blob location. " +
                "Expected azure://<container>/<key>, az://<container>/<key>, or abfss://<filesystem>@<host>/<key>.");
        }
        if (uri.Container.IndexOfAny(CredentialMarks) >= 0)
        {
            throw new InvalidOperationException(
                "The location is not a valid Azure Blob location: its container holds ':' or '@'. Credentials go in " +
                "--azure-connection-string, --azure-sas or --azure-account-key, never in the location.");
        }
        return uri;
    }

    private static readonly char[] CredentialMarks = [':', '@'];
}
