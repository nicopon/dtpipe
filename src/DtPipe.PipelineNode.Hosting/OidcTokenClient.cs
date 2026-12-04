using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>The provider answered and refused the client: no identity of that name holds this secret there. The coordinator is reachable.</summary>
internal sealed class TokenRefusedException(string clientId, string provider, string reason)
    : InvalidOperationException($"The identity provider refused {clientId}: {reason}")
{
    public string ClientId { get; } = clientId;

    /// <summary>The provider's address (scheme, host and port): where the client is judged.</summary>
    public string Provider { get; } = provider;

    public string Reason { get; } = reason;
}

/// <summary>
/// Obtains this node's tokens from its OpenID Connect provider (client credentials), and reuses one
/// until shortly before it expires; <c>fresh</c> asks for a new one, which is what TransportR's retry
/// after a 401 needs. The provider is <c>Oidc:Authority</c> when given, else the one the coordinator's protected resource metadata names:
/// for a secret that is a coordinator's key (<see cref="CoordinatorApi.ClientIdOfKey"/>) the issuer at the coordinator's own address, or the
/// only one it names, so the key never goes to a provider listed first; else the first. Its token endpoint comes from its discovery document, read once. The client is
/// <c>Oidc:ClientId</c> when given, else the identity a key names, else the node's name, and
/// its secret <c>Oidc:ClientSecret</c> or <c>Oidc:ClientSecretFile</c>, read once when the client is made (<see cref="SecretReference"/>), or what a provider gives each time a token is requested. What the token entitles the node
/// to is decided by the coordinator, never here.
/// </summary>
internal sealed class OidcTokenClient(NodeOidcOptions options, string nodeName, string coordinatorUrl) : IDisposable
{
    private static readonly TimeSpan Margin = TimeSpan.FromMinutes(2);

    private readonly SecretSource _source = SecretOf(options);

    /// <summary>How the secret is given: <see cref="Fixed"/> is the text of a value or a file, null for a provider, which only <see cref="Get"/> asks.</summary>
    private sealed record SecretSource(string? Fixed, Func<CancellationToken, ValueTask<string>> Get);

    // A value or a file is read once, now: a start that cannot read it stops by the setting's name. A provider is asked each time a
    // token is requested, so a rotated key is the one a 401's retry presents. What it fails with is kept as the inner exception, out
    // of the message.
    private static SecretSource SecretOf(NodeOidcOptions options)
    {
        if (options.ClientSecretProvider is { } provider)
            return new SecretSource(null, async ct =>
            {
                string secret;
                try
                {
                    secret = await provider(ct);
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    throw new InvalidOperationException($"The Oidc client secret provider failed: {ex.GetType().Name}.", ex);
                }
                return string.IsNullOrEmpty(secret) ? throw new InvalidOperationException("The Oidc client secret provider returned an empty secret.") : secret;
            });
        var value = string.IsNullOrEmpty(options.ClientSecretFile)
            ? SecretReference.Read(options.ClientSecret, "DtPipeNode:Oidc:ClientSecret")
            : SecretReference.ReadFile(options.ClientSecretFile, "DtPipeNode:Oidc:ClientSecretFile");
        return new SecretSource(value, _ => ValueTask.FromResult(value));
    }

    private sealed record Discovery([property: JsonPropertyName("token_endpoint")] string TokenEndpoint);

    private sealed record ResourceMetadata([property: JsonPropertyName("authorization_servers")] string[]? AuthorizationServers);

    private sealed record TokenResponse(
        [property: JsonPropertyName("access_token")] string AccessToken,
        [property: JsonPropertyName("expires_in")] int ExpiresIn);

    private sealed record CachedToken(string Value, DateTimeOffset Expires);

    private readonly HttpClient _http = new(NewHandler()) { Timeout = TimeSpan.FromSeconds(15) };

    /// <summary>
    /// The system's proxy, answered with the credentials its address carries, else with the process's identity on a Negotiate or
    /// NTLM challenge, as TransportR's client and the control channel (<see cref="ProcessProxy"/>) answer it.
    /// </summary>
    internal static SocketsHttpHandler NewHandler() => new() { DefaultProxyCredentials = System.Net.CredentialCache.DefaultCredentials };
    private readonly SemaphoreSlim _gate = new(1, 1);
    private string? _tokenEndpoint;
    private volatile CachedToken? _cached;
    private long _generation;

    // The identity a key names: only a secret given as a value or a file is known before a token is asked, so a provider's is not read here.
    private string? KeyClientId => CoordinatorApi.ClientIdOfKey(_source.Fixed);

    public string ClientId => !string.IsNullOrWhiteSpace(options.ClientId) ? options.ClientId : KeyClientId ?? nodeName;

    /// <summary>Discards any cached token so the next <see cref="GetAsync"/> fetches a new one.</summary>
    public void Invalidate()
    {
        Interlocked.Increment(ref _generation);
        _cached = null;
    }

    public async Task<string> GetAsync(bool fresh = false, CancellationToken ct = default)
    {
        if (!fresh && _cached is { } fast && DateTimeOffset.UtcNow < fast.Expires - Margin) return fast.Value;
        await _gate.WaitAsync(ct);
        try
        {
            if (!fresh && _cached is { } cached && DateTimeOffset.UtcNow < cached.Expires - Margin) return cached.Value;
            var generation = Volatile.Read(ref _generation);
            _tokenEndpoint ??= await DiscoverAsync(ct);

            var form = new Dictionary<string, string>
            {
                ["grant_type"] = "client_credentials",
                ["client_id"] = ClientId,
                ["client_secret"] = await _source.Get(ct),
            };
            if (!string.IsNullOrWhiteSpace(options.Scope)) form["scope"] = options.Scope;
            using var content = new FormUrlEncodedContent(form);
            using var response = await _http.PostAsync(_tokenEndpoint, content, ct);
            if (!response.IsSuccessStatusCode)
                throw new TokenRefusedException(ClientId, new Uri(_tokenEndpoint!).GetLeftPart(UriPartial.Authority), Describe((int)response.StatusCode, await response.Content.ReadAsStringAsync(ct)));
            var token = await response.Content.ReadFromJsonAsync<TokenResponse>(ct) ?? throw new InvalidOperationException("Empty token response.");
            var next = new CachedToken(token.AccessToken, DateTimeOffset.UtcNow.AddSeconds(token.ExpiresIn));
            if (Volatile.Read(ref _generation) == generation) _cached = next;
            return next.Value;
        }
        finally
        {
            _gate.Release();
        }
    }

    // An OAuth error answer reads "error: description"; any other body is shown as it came.
    private static string Describe(int status, string body)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            var root = document.RootElement;
            if (root.TryGetProperty("error", out var error) && error.GetString() is { Length: > 0 } code)
                return root.TryGetProperty("error_description", out var description) && description.GetString() is { Length: > 0 } text
                    ? $"{code}: {text}"
                    : code;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException) { }
        return $"{status} {body}";
    }

    private async Task<string> DiscoverAsync(CancellationToken ct)
    {
        var authority = string.IsNullOrWhiteSpace(options.Authority) ? await AuthorityOfCoordinatorAsync(ct) : options.Authority;
        var url = authority.TrimEnd('/') + "/.well-known/openid-configuration";
        var discovery = await _http.GetFromJsonAsync<Discovery>(url, ct)
            ?? throw new InvalidOperationException($"{url}: empty discovery document.");
        return discovery.TokenEndpoint;
    }

    // The node posts its secret to whatever this names: a coordinator reached over HTTPS names a provider over HTTPS only. A key goes to the
    // issuer at the coordinator's own address, or to the only one it names, so a provider a coordinator lists first never receives it.
    private async Task<string> AuthorityOfCoordinatorAsync(CancellationToken ct)
    {
        var url = coordinatorUrl.TrimEnd('/') + "/.well-known/oauth-protected-resource";
        var metadata = await _http.GetFromJsonAsync<ResourceMetadata>(url, ct) ?? throw new InvalidOperationException($"{url}: empty document.");
        var servers = metadata.AuthorizationServers ?? [];
        var issuer = KeyClientId is null ? servers.FirstOrDefault() : KeyIssuerOf(servers);
        if (issuer is null) throw new InvalidOperationException($"{coordinatorUrl} names no identity provider: set Oidc:Authority.");
        if (!Uri.TryCreate(issuer, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https"))
            throw new InvalidOperationException($"{coordinatorUrl} names '{issuer}' as its identity provider, which is no address.");
        if (coordinatorUrl.StartsWith("https://", StringComparison.OrdinalIgnoreCase) && uri.Scheme != "https")
            throw new InvalidOperationException($"{coordinatorUrl} is reached over HTTPS but names an identity provider over HTTP: refused.");
        return issuer;
    }

    // The coordinator's own issuer, or the only one it names (behind a proxy its issuer is its public address, not the one the node reaches
    // it at). Several, none of them its own address: which one holds the key is the operator's word.
    private string? KeyIssuerOf(string[] servers)
    {
        var own = servers.FirstOrDefault(s => SameAddress(s, coordinatorUrl));
        if (own is not null) return own;
        return servers.Length switch
        {
            0 => null,
            1 => servers[0],
            _ => throw new InvalidOperationException(
                $"{coordinatorUrl} names several issuers, none at its own address, and the node's secret is a coordinator's key: set Oidc:Authority (--authority) to the one that holds it."),
        };
    }

    internal static bool SameAddress(string a, string b)
    {
        if (Uri.TryCreate(a, UriKind.Absolute, out var ua) && Uri.TryCreate(b, UriKind.Absolute, out var ub))
            return string.Equals(ua.Scheme, ub.Scheme, StringComparison.OrdinalIgnoreCase)
                && string.Equals(ua.Host, ub.Host, StringComparison.OrdinalIgnoreCase)
                && ua.Port == ub.Port
                && string.Equals(ua.AbsolutePath.TrimEnd('/'), ub.AbsolutePath.TrimEnd('/'), StringComparison.Ordinal);
        return string.Equals(a.TrimEnd('/'), b.TrimEnd('/'), StringComparison.OrdinalIgnoreCase);
    }

    public void Dispose() => _http.Dispose();
}
