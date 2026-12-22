using System.Globalization;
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
    string? Endpoint, string? Region, bool? PathStyle);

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
        .SelectMany(values => values.Where(v => IsSecret(v.Key)).Select(v => v.Value));

    /// <summary>The keys of each prefix that names a bucket.</summary>
    public IEnumerable<IcebergS3Grant> S3Prefixes => credentials
        .Where(c => ScopeOf(c.Prefix) is not null)
        .Select(c => S3Of(c.Prefix, c.Config))
        .OfType<IcebergS3Grant>();

    /// <summary>
    /// The keys for <paramref name="location"/>: those of the longest prefix above it, else those of the table's
    /// configuration, else null.
    /// </summary>
    public IcebergS3Grant? S3For(StorageLocation location)
    {
        (StorageLocation? Scope, IcebergS3Grant Grant)? best = null;
        foreach (var credential in credentials)
        {
            var scope = ScopeOf(credential.Prefix);
            if (scope is null ? !IsWholeStore(credential.Prefix) : !location.IsUnder(scope)) continue;
            if (S3Of(scope is null ? null : credential.Prefix, credential.Config) is not { } grant) continue;
            // The prefixes above one location stand one under another.
            if (best is not { } held || held.Scope is null || (scope is not null && scope.IsUnder(held.Scope))) best = (scope, grant);
        }
        return best?.Grant ?? S3Of(null, config);
    }

    // A prefix is compared as a location, never as a text: s3a names the store s3 does, and orders is not above orders-old.
    private static StorageLocation? ScopeOf(string prefix)
        => S3Schemes.Any(s => prefix.StartsWith(s + "://", StringComparison.Ordinal) && prefix.Length > s.Length + 3)
           && StorageLocation.TryParse(prefix, out var scope) ? scope : null;

    /// <summary>Whether the prefix is a scheme alone, for every bucket.</summary>
    private static bool IsWholeStore(string prefix) => S3Schemes.Any(s => prefix == s || prefix == s + "://");

    private static readonly string[] S3Schemes = ["s3", "s3a", "s3n"];

    // The keys, their token and their end come from one source. How the store is reached may be in the configuration alone.
    private IcebergS3Grant? S3Of(string? prefix, IReadOnlyDictionary<string, string> keys)
    {
        if (Text(keys, "s3.access-key-id") is not { } access || Text(keys, "s3.secret-access-key") is not { } secret) return null;
        return new IcebergS3Grant(prefix, access, secret, Text(keys, "s3.session-token"),
            EndOf(keys),
            Setting("s3.endpoint"), Setting("s3.region") ?? Setting("client.region"),
            bool.TryParse(Setting("s3.path-style-access"), out var path) ? path : null);

        string? Setting(string name) => Text(keys, name) ?? Text(config, name);
    }

    // The first name is the protocol's; servers also give the end of any credential under the others.
    private static DateTimeOffset? EndOf(IReadOnlyDictionary<string, string> keys)
    {
        var end = Text(keys, "s3.session-token-expires-at-ms") ?? Text(keys, "expires-at-ms") ?? Text(keys, "expiration-time");
        return long.TryParse(end, NumberStyles.None, CultureInfo.InvariantCulture, out var ms) && ms <= DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()
            ? DateTimeOffset.FromUnixTimeMilliseconds(ms) : null;
    }

    private static string? Text(IReadOnlyDictionary<string, string> values, string name)
        => values.TryGetValue(name, out var value) && !string.IsNullOrWhiteSpace(value) ? value : null;

    private static bool IsSecret(string name)
        => name is "token" or "s3.access-key-id" or "s3.secret-access-key" or "s3.session-token" or "gcs.oauth2.token"
           || name.StartsWith("adls.sas-token.", StringComparison.Ordinal);
}
