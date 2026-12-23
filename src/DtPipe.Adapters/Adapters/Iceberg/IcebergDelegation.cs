using System.Globalization;
using DtPipe.Adapters.Azure;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.IO;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// The S3 keys a catalog hands out, and how it says their store is reached. What it does not say is null: the
/// <c>Prefix</c> the keys are for, when they stop working (<c>Expires</c>), the store's address.
/// </summary>
internal sealed record IcebergS3Grant(
    string? Prefix, string AccessKey, string SecretKey, string? SessionToken, DateTimeOffset? Expires,
    string? Endpoint, string? Region, bool? PathStyle) : IIcebergGrant
{
    /// <summary>A key with no session token and no end is a lasting one.</summary>
    public bool Lasts => Expires is null && SessionToken is null;
}

/// <summary>
/// The SAS a catalog hands out for a storage account, without its <c>?</c>, and the account's Blob endpoint when the
/// catalog says it.
/// </summary>
internal sealed record IcebergAzureGrant(string Sas, DateTimeOffset? Expires, Uri? Endpoint) : IIcebergGrant
{
    public bool Lasts => false;
}

/// <summary>
/// What a REST catalog's answer to a table's load hands out for the table's files, in the two forms the protocol has: a list
/// of <c>storage-credentials</c>, each for the locations under its prefix, or the keys among the table's <c>config</c>.
/// </summary>
internal sealed class IcebergDelegation(
    IReadOnlyDictionary<string, string> config, IReadOnlyList<RestStorageCredential> credentials)
{
    /// <summary>The header that asks a catalog for keys, as a property of its client.</summary>
    public static KeyValuePair<string, string> Request { get; } = new("header.X-Iceberg-Access-Delegation", "vended-credentials");

    /// <param name="catalog">The catalog that answered.</param>
    /// <param name="table">The table as <paramref name="catalog"/> itself returned it.</param>
    public static IcebergDelegation Of(RestCatalog catalog, Table table)
        => new(catalog.GetTableConfig(table), catalog.GetStorageCredentials(table));

    /// <summary>Every secret of the answer, those dtpipe has no use for included.</summary>
    public IEnumerable<string> Secrets => credentials.Select(c => c.Config).Prepend(config)
        .SelectMany(values => values.SelectMany(v => SecretsIn(v.Key, v.Value)));

    /// <summary>The keys of each prefix that names a bucket.</summary>
    public IEnumerable<IcebergS3Grant> S3Prefixes => credentials
        .Where(c => ScopeOf(c.Prefix)?.NormalizedScheme == "s3")
        .Select(c => S3Of(c.Prefix, c.Config))
        .OfType<IcebergS3Grant>();

    /// <summary>The SAS of each prefix that names a container, and the location the prefix is.</summary>
    public IEnumerable<(StorageLocation Scope, IcebergAzureGrant Grant)> AzurePrefixes => credentials
        .Select(c => (Scope: ScopeOf(c.Prefix), c.Config))
        .Where(c => c.Scope?.NormalizedScheme == "azure")
        .Select(c => (Scope: c.Scope!, Grant: AzureOf(c.Scope!, c.Config)))
        .Where(c => c.Grant is not null)
        .Select(c => (c.Scope, c.Grant!));

    /// <summary>
    /// The keys for <paramref name="location"/>: those of the longest prefix above it, else those of the table's
    /// configuration, else null.
    /// </summary>
    public IcebergS3Grant? S3For(StorageLocation location) => Nearest(location, S3Of);

    /// <summary>The SAS for <paramref name="location"/>, found as <see cref="S3For"/> finds keys.</summary>
    public IcebergAzureGrant? AzureFor(StorageLocation location) => Nearest(location, (_, keys) => AzureOf(location, keys));

    private T? Nearest<T>(StorageLocation location, Func<string?, IReadOnlyDictionary<string, string>, T?> read) where T : class
    {
        (StorageLocation? Scope, T Grant)? best = null;
        foreach (var credential in credentials)
        {
            var scope = ScopeOf(credential.Prefix);
            if (scope is null ? !IsWholeStore(credential.Prefix) : !location.IsUnder(scope)) continue;
            if (read(scope is null ? null : credential.Prefix, credential.Config) is not { } grant) continue;
            // The prefixes above one location stand one under another.
            if (best is not { } held || held.Scope is null || (scope is not null && scope.IsUnder(held.Scope))) best = (scope, grant);
        }
        return best?.Grant ?? read(null, config);
    }

    // A prefix is compared as a location, never as a text: s3a names the store s3 does, and orders is not above orders-old.
    private static StorageLocation? ScopeOf(string prefix)
    {
        var at = prefix.IndexOf("://", StringComparison.Ordinal);
        if (at < 0 || prefix.Length == at + 3) return null;
        var (scheme, rest) = (prefix[..at], prefix[(at + 3)..]);
        if (scheme == "https")
        {
            // The address of a container, for tables a catalog locates with abfss://. The library takes the two for one
            // location on the hosts it knows as Azure's alone, so the prefix is spelled as the locations are.
            var parts = rest.Split('/', 3);
            if (parts.Length < 2 || parts[1].Length == 0) return null;
            prefix = $"abfss://{parts[1]}@{parts[0]}/{(parts.Length > 2 ? parts[2] : null)}";
        }
        else if (!Schemes.Contains(scheme)) return null;
        return StorageLocation.TryParse(prefix, out var scope) ? scope : null;
    }

    /// <summary>Whether the prefix is a scheme alone, for every bucket or container.</summary>
    private static bool IsWholeStore(string prefix) => Schemes.Any(s => prefix == s || prefix == s + "://");

    private static readonly string[] Schemes = ["s3", "s3a", "s3n", "abfs", "abfss"];

    // The keys, their token and their end come from one source. How the store is reached may be in the configuration alone.
    private IcebergS3Grant? S3Of(string? prefix, IReadOnlyDictionary<string, string> keys)
    {
        if (Text(keys, "s3.access-key-id") is not { } access || Text(keys, "s3.secret-access-key") is not { } secret) return null;
        return new IcebergS3Grant(prefix, access, secret, Text(keys, "s3.session-token"),
            EndOf(keys, "s3.session-token-expires-at-ms"),
            Setting(keys, "s3.endpoint"), Setting(keys, "s3.region") ?? Setting(keys, "client.region"),
            bool.TryParse(Setting(keys, "s3.path-style-access"), out var path) ? path : null);
    }

    // A SAS is named after the host the location names, or after its account alone. The account's connection string is, in
    // the protocol's own client, the address of its endpoint.
    private IcebergAzureGrant? AzureOf(StorageLocation location, IReadOnlyDictionary<string, string> keys)
    {
        var host = location.NormalizedAuthority;
        string[] names = [host.Replace(".blob.", ".dfs.", StringComparison.Ordinal), host, host.Split('.')[0]];
        foreach (var name in names)
        {
            if (Text(keys, SasToken + "." + name)?.TrimStart('?') is not { Length: > 0 } sas) continue;
            var endpoint = names.Select(n => Setting(keys, ConnectionString + "." + n)).FirstOrDefault(e => e is not null);
            return new IcebergAzureGrant(sas, EndOf(keys, "adls.sas-token-expires-at-ms." + name) ?? EndOf(sas), BlobEndpoint(endpoint));
        }
        return null;
    }

    private static Uri? BlobEndpoint(string? connection)
        => Address(connection) is { } uri
            ? new UriBuilder(uri) { Host = uri.Host.Replace(".dfs.", ".blob.", StringComparison.OrdinalIgnoreCase), Query = null }.Uri
            : null;

    private static Uri? Address(string? connection)
        => Uri.TryCreate(connection, UriKind.Absolute, out var uri) && uri.Scheme is "http" or "https" ? uri : null;

    private string? Setting(IReadOnlyDictionary<string, string> keys, string name) => Text(keys, name) ?? Text(config, name);

    // The first name is the protocol's; servers also give the end of any credential under the others.
    private static DateTimeOffset? EndOf(IReadOnlyDictionary<string, string> keys, string name)
    {
        var end = Text(keys, name) ?? Text(keys, "expires-at-ms") ?? Text(keys, "expiration-time");
        return long.TryParse(end, NumberStyles.None, CultureInfo.InvariantCulture, out var ms) && ms <= DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()
            ? DateTimeOffset.FromUnixTimeMilliseconds(ms) : null;
    }

    /// <summary>The end a SAS says itself, in its <c>se</c> field.</summary>
    private static DateTimeOffset? EndOf(string sas)
        => sas.Split('&').FirstOrDefault(field => field.StartsWith("se=", StringComparison.Ordinal)) is { } field
           && DateTimeOffset.TryParse(Uri.UnescapeDataString(field[3..]), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var end)
            ? end : null;

    private static string? Text(IReadOnlyDictionary<string, string> values, string name)
        => values.TryGetValue(name, out var value) && !string.IsNullOrWhiteSpace(value) ? value : null;

    private const string SasToken = "adls.sas-token";
    private const string ConnectionString = "adls.connection-string";

    // A client of another language reads the names of one account bare, without the account.
    private static IEnumerable<string> SecretsIn(string name, string value) => name switch
    {
        "token" or "s3.access-key-id" or "s3.secret-access-key" or "s3.session-token" or "gcs.oauth2.token"
            or "adls.token" or "adls.account-key" or "adls.auth.shared-key.account.key" or "adls.client-secret" => [value],
        _ when IsNamed(name, SasToken) => AzureBlobClientFactory.Secrets(null, null, value),
        _ when !IsNamed(name, ConnectionString) => [],
        // An address keeps its secret in its query, a SAS.
        _ when Address(value) is { } address => AzureBlobClientFactory.Secrets(null, null, address.Query),
        _ => AzureBlobClientFactory.Secrets(value, null, null),
    };

    private static bool IsNamed(string name, string setting)
        => name.StartsWith(setting, StringComparison.Ordinal) && (name.Length == setting.Length || name[setting.Length] == '.');
}
