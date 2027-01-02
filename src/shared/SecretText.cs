using System.Text;
using System.Text.RegularExpressions;

namespace DtPipe.Shared;

/// <summary>
/// What the words of a text say of a credential: the keys that name one, the shapes that are one, and whether a value spells it
/// out or points at it. One vocabulary, compiled into the assemblies that read a text for it and cannot reference each other
/// (DtPipe.Core masks with it, DtPipe.Jobs refuses with it), so no two of them disagree about one key.
/// </summary>
internal static class SecretText
{
    private const string KeyringPrefix = "keyring://";

    /// <summary>
    /// Credentials inside a URI: <c>scheme://user:password@host</c>. A connection string may embed one, and prose may quote one.
    /// </summary>
    internal static readonly Regex UriCredentials = new(
        @"(?<prefix>[a-zA-Z0-9+.-]+://[^:/@\s]+:)(?<password>[^@\s]+)(?<suffix>@)",
        RegexOptions.IgnoreCase | RegexOptions.Compiled);

    /// <summary>
    /// An identity key a coordinator issues, <c>dtp_{client id}_{secret}</c>: recognisable by its shape alone, so it is masked
    /// wherever it stands, under any key or none. The client id stays readable; the secret is 43 base64url characters, matched
    /// as "43 or more" so that a longer run is masked whole rather than cut.
    /// </summary>
    internal static readonly Regex IdentityKey = new(
        @"(?<prefix>dtp_[a-z0-9][a-z0-9-]*_)[A-Za-z0-9_-]{43,}",
        RegexOptions.Compiled);

    /// <summary>
    /// A <c>key=value</c> pair anywhere in free text. The key is captured greedily — <see cref="NamesCredential"/> runs on its
    /// normalised form, so a key buried in a larger token is still seen.
    /// </summary>
    internal static readonly Regex KeyValue = new(
        @"(?<key>[A-Za-z0-9_.\- ]*[A-Za-z0-9_.\-]\s*=\s*)(?<value>[^;]+)",
        RegexOptions.Compiled);

    /// <summary>A <c>${{…}}</c> token, the form a job file's indirections take.</summary>
    private static readonly Regex InterpolationToken = new(
        @"\$\{\{[^}]+\}\}",
        RegexOptions.Compiled);

    /// <summary>
    /// Keys whose value carries no credential, so a masked connection string prints them. Normalised form: lower case, with
    /// spaces, underscores, hyphens and dots removed, so one entry covers <c>User Id</c>, <c>user_id</c> and <c>UserID</c>.
    ///
    /// <para>
    /// The list is a parameter of the rule, not a set of special cases: a key missing from it is
    /// masked, which costs a less specific diagnostic and never a leak. Adding a driver's
    /// vocabulary is therefore always safe, and forgetting to is never unsafe.
    /// </para>
    /// </summary>
    private static readonly HashSet<string> SafeKeys = new(StringComparer.Ordinal)
    {
        // Address of the target
        "server", "host", "hostname", "datasource", "address", "networkaddress", "endpoint",
        "blobendpoint", "port", "region", "accountname", "container", "bucket", "path", "file",
        // What is being addressed on it
        "database", "db", "catalog", "initialcatalog", "schema", "table", "format", "compression",
        // Identity, which names the account without authenticating it
        "userid", "uid", "username", "user", "login", "accesskeyid", "keyid",
        // Transport and session settings
        "provider", "driver", "protocol", "defaultendpointsprotocol", "urlstyle", "mode", "cache",
        "version", "readonly", "pooling", "minpoolsize", "maxpoolsize", "timeout", "connecttimeout",
        "connectiontimeout", "commandtimeout", "charset", "encoding", "sslmode", "ssl", "encrypt",
        "trustservercertificate", "integratedsecurity", "applicationname", "applicationintent",
        "localinfile", "allowloadlocalinfile", "allowpublickeyretrieval", "multipleactiveresultsets",
    };

    /// <summary>
    /// Words that make a key name a credential, tested as substrings of the normalised key.
    ///
    /// <para>
    /// Substring rather than word boundary, because <c>\b</c> does not break on <c>_</c> nor before
    /// a capital: it finds no boundary in <c>s3_secret_access_key</c> or <c>SecretAccessKey</c>, and
    /// a maintainer who restores it reopens both — along with <c>AccountKey</c> and
    /// <c>SharedAccessSignature</c>, four forms this product builds itself.
    /// </para>
    /// </summary>
    private static readonly string[] SensitiveFragments =
    {
        "password", "pwd", "passwd", "passphrase", "secret", "token", "credential",
        "accountkey", "accesskey", "apikey", "authkey", "privatekey", "signature", "sharedaccess",
    };

    /// <summary>Keys that are sensitive on their own but too short to match as substrings.</summary>
    private static readonly HashSet<string> SensitiveKeys = new(StringComparer.Ordinal)
    {
        "pass", "key", "auth", "sas", "sig", "authorization",
    };

    /// <summary>Whether <paramref name="key"/> is known to carry no credential.</summary>
    internal static bool IsSafeKey(string key) => SafeKeys.Contains(Normalize(key));

    /// <summary>Whether the key part of a <see cref="KeyValue"/> match, as captured, names a credential.</summary>
    internal static bool NamesCredential(string captured)
    {
        var key = Normalize(TrailingKey(captured));
        if (key.Length == 0) return false;

        // One vocabulary for the masks and the judge. Without this, "AccessKeyId" — a public identifier a masked connection
        // string prints — is masked in free text for containing "accesskey", and the two disagree about the same key.
        if (SafeKeys.Contains(key)) return false;
        if (SensitiveKeys.Contains(key)) return true;

        foreach (var fragment in SensitiveFragments)
        {
            if (key.Contains(fragment, StringComparison.Ordinal)) return true;
        }
        return false;
    }

    /// <summary>Whether the text, as written, spells a credential out instead of pointing at one.</summary>
    internal static bool CarriesLiteral(string? text)
    {
        if (string.IsNullOrWhiteSpace(text)) return false;

        if (IdentityKey.IsMatch(text)) return true;

        foreach (Match match in UriCredentials.Matches(text))
            if (!IsIndirection(match.Groups["password"].Value)) return true;

        foreach (Match match in KeyValue.Matches(text))
        {
            if (!NamesCredential(match.Groups["key"].Value)) continue;
            if (!IsIndirection(match.Groups["value"].Value)) return true;
        }

        return false;
    }

    /// <summary>Whether the whole text is a reference to an entry of the credential store.</summary>
    internal static bool IsKeyringReference(string text) => text.StartsWith(KeyringPrefix, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// A value that names a secret rather than holding one. Whole-value test: <c>abc${{SUFFIX}}</c>
    /// still puts <c>abc</c> in the file, so only a value left empty by removing its tokens counts.
    /// One pair of matching quotes around the value is stepped over first, since a reference written
    /// into SQL is a string literal (<c>SET s3_access_key_id='${{keyring://aws-key}}'</c>); the pair
    /// carries no secret, and what stands inside it is judged as a bare value is.
    /// </summary>
    private static bool IsIndirection(string value)
    {
        var trimmed = value.Trim();
        if (trimmed.Length >= 2 && trimmed[0] is '\'' or '"' && trimmed[^1] == trimmed[0])
            trimmed = trimmed[1..^1].Trim();
        if (trimmed.Length == 0) return true;
        if (IsKeyringReference(trimmed)) return true;
        return InterpolationToken.Replace(trimmed, string.Empty).Trim().Length == 0;
    }

    /// <summary>
    /// The key of a loose match, minus whatever prose preceded it. <c>"SET s3_secret_access_key="</c>
    /// and <c>"the account AccountKey="</c> both keep only the last space-separated token.
    /// </summary>
    private static string TrailingKey(string captured)
    {
        var key = captured.TrimEnd().TrimEnd('=').TrimEnd();
        var space = key.LastIndexOf(' ');
        return space < 0 ? key : key.Substring(space + 1);
    }

    /// <summary>Lower case with the separators drivers disagree about removed.</summary>
    private static string Normalize(string key)
    {
        var sb = new StringBuilder(key.Length);
        foreach (var c in key)
        {
            if (c is ' ' or '_' or '-' or '.') continue;
            sb.Append(char.ToLowerInvariant(c));
        }
        return sb.ToString();
    }
}
