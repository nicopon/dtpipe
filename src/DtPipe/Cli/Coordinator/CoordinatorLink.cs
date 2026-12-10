using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using DtPipe.Cli.Node;
using DtPipe.Cli.Security;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Cli.Coordinator;

/// <summary>Why the studio could not reach or use its coordinator, in words a person acts on.</summary>
public sealed class CoordinatorLinkException(string message, bool answered = false) : Exception(message)
{
    /// <summary>
    /// The coordinator answered the request and refused what it asked (a brick its node did not read); false when the link itself
    /// failed: no answer, a session it no longer accepts.
    /// </summary>
    public bool Answered { get; } = answered;
}

/// <summary>
/// What the page is told of the link: the coordinator's address, whether a person is signed in, why
/// not, and who; <c>ByKey</c> when the studio signs in with a key rather than through the browser; <c>Unreachable</c>
/// the words of the last exchange that got no answer (the coordinator or its provider), null once one is answered. Never a token, never the key.
/// </summary>
public sealed record CoordinatorStatus(
    string Url, string State, string? Reason, CoordinatorMe? Me, string StudioVersion, int Contract, bool ByKey = false, string? Unreachable = null);

/// <summary>
/// The studio's link to one coordinator, named on the command line or connected from the page by the person: a token
/// goes to that origin only. A person signs in the way an MCP client does: the coordinator's protected resource
/// metadata (RFC 9728) names its provider and its studio client, the provider's discovery document its
/// endpoints, then authorization code with PKCE (S256) through the browser, back to this studio's
/// loopback <c>/callback</c> (RFC 8252). Given a key the coordinator made for the person, the studio
/// opens no browser: the metadata must say the coordinator signs people in with a key, and the key is
/// exchanged (client credentials) at the token endpoint of the authorization server that is the
/// coordinator's own address, issuer equal and on that origin, and presented again to renew. The
/// tokens and the key live in this process's memory only, never in a response or the page; the access
/// token is renewed ahead of its expiry, and a refused renewal signs the person out with the reason.
/// Every request goes to the coordinator's origin only, follows no redirect and carries the CSRF header
/// the coordinator requires.
/// </summary>
public sealed class CoordinatorLink : IDisposable
{
    public const string Callback = "/callback";

    /// <summary>How long before its expiry an access token is renewed.</summary>
    public static readonly TimeSpan Margin = TimeSpan.FromMinutes(2);

    /// <summary>How long <see cref="ProbeAsync"/> waits for the coordinator.</summary>
    public static readonly TimeSpan ProbeBound = TimeSpan.FromSeconds(5);

    /// <summary>How long a sign-in started from the page may take to come back.</summary>
    public static readonly TimeSpan PendingLifetime = TimeSpan.FromMinutes(10);

    public const string SignedOut = "signed-out";
    public const string SigningIn = "signing-in";
    public const string SignedIn = "signed-in";

    private const string Scopes = "openid email profile offline_access";

    private sealed record Discovery(string Issuer, string AuthorizationEndpoint, string TokenEndpoint, string ClientId);

    private sealed record Pending(string State, string Verifier, string RedirectUri, DateTimeOffset Expires);

    private sealed record Tokens(string Access, string? Refresh, DateTimeOffset Expires);

    private sealed record OpenIdConfiguration(
        [property: JsonPropertyName("issuer")] string? Issuer,
        [property: JsonPropertyName("authorization_endpoint")] string? AuthorizationEndpoint,
        [property: JsonPropertyName("token_endpoint")] string? TokenEndpoint);

    private sealed record TokenResponse(
        [property: JsonPropertyName("access_token")] string? AccessToken,
        [property: JsonPropertyName("refresh_token")] string? RefreshToken,
        [property: JsonPropertyName("expires_in")] int? ExpiresIn);

    private sealed record TokenError(
        [property: JsonPropertyName("error")] string? Error,
        [property: JsonPropertyName("error_description")] string? Description);

    private readonly Uri _origin;
    private readonly string? _key;
    private readonly string? _keyClientId;
    private readonly HttpClient _http;
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _renewal = new(1, 1);
    private readonly object _lock = new();
    private Discovery? _discovery;
    private Pending? _pending;
    private Tokens? _tokens;
    private CoordinatorMe? _me;
    private string? _reason;
    private string? _unreachable;
    private bool _keySigningIn;
    private BrickCatalogView? _catalog;

    /// <param name="coordinator">The coordinator's address: its origin is the only one a token or the key is sent to.</param>
    /// <param name="key">A key the coordinator made for the person, already read from its reference; none to sign in through the browser.</param>
    public CoordinatorLink(Uri coordinator, TimeProvider? time = null, string? key = null)
    {
        if (!coordinator.IsAbsoluteUri || coordinator.Scheme is not ("http" or "https") || coordinator.UserInfo.Length > 0
            || coordinator.AbsolutePath != "/" || coordinator.Query.Length > 0 || coordinator.Fragment.Length > 0)
            throw new CoordinatorLinkException($"'{coordinator}' is no coordinator address: give its origin, as http(s)://host[:port].");
        if (key is not null)
            _keyClientId = CoordinatorApi.ClientIdOfKey(key)
                ?? throw new CoordinatorLinkException($"The key given is no key a coordinator makes ({CoordinatorApi.KeyPrefix}…): copy it again from the coordinator.");
        _key = key;
        _origin = new Uri(coordinator.GetLeftPart(UriPartial.Authority));
        _time = time ?? TimeProvider.System;
        _http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false, UseCookies = false }) { Timeout = RequestTimeout };
    }

    /// <summary>
    /// Longer than the 40 seconds the coordinator waits for a node to read a brick: a slow read ends at the coordinator, with its
    /// answer, never by the studio giving up first and the coordinator finding its caller gone.
    /// </summary>
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(50);

    public Uri Origin => _origin;

    /// <summary>The studio signs in with a key, never through the browser.</summary>
    public bool ByKey => _key is not null;

    /// <summary>This dtpipe's version, as <c>dtpipe --version</c> prints it.</summary>
    public static string StudioVersion { get; } =
        typeof(CoordinatorLink).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "unknown";

    public CoordinatorStatus Status()
    {
        lock (_lock)
        {
            var state = _tokens is not null ? SignedIn
                : _keySigningIn || _pending is not null && _time.GetUtcNow() < _pending.Expires ? SigningIn : SignedOut;
            return new CoordinatorStatus(Url, state, _reason, _tokens is null ? null : _me, StudioVersion, CoordinatorApi.Contract, ByKey, _unreachable);
        }
    }

    private string Url => _origin.ToString().TrimEnd('/');

    /// <summary>
    /// Starts a sign-in: the address the page opens at the provider. One sign-in waits at a time; a new
    /// one replaces it.
    /// </summary>
    public async Task<string> BeginSignInAsync(int studioPort, CancellationToken ct)
    {
        if (ByKey) throw new CoordinatorLinkException("This studio signs in with the key it was started with, not through the browser.");
        var discovery = await DiscoverAsync(ct);
        var verifier = Base64Url(RandomNumberGenerator.GetBytes(32));
        var state = Base64Url(RandomNumberGenerator.GetBytes(24));
        var redirect = $"http://127.0.0.1:{studioPort}{Callback}";
        lock (_lock) _pending = new Pending(state, verifier, redirect, _time.GetUtcNow() + PendingLifetime);
        var query = string.Join('&', new Dictionary<string, string>
        {
            ["client_id"] = discovery.ClientId,
            ["response_type"] = "code",
            ["redirect_uri"] = redirect,
            ["scope"] = Scopes,
            ["state"] = state,
            ["code_challenge"] = Base64Url(SHA256.HashData(Encoding.ASCII.GetBytes(verifier))),
            ["code_challenge_method"] = "S256",
        }.Select(kv => $"{kv.Key}={Uri.EscapeDataString(kv.Value)}"));
        return discovery.AuthorizationEndpoint + (discovery.AuthorizationEndpoint.Contains('?') ? "&" : "?") + query;
    }

    /// <summary>
    /// The provider's answer, brought back by the browser to <c>/callback</c>: the code is exchanged here,
    /// server to server. Returns who signed in. The <paramref name="state"/> must be the one waiting, used
    /// once and in time; an unknown one leaves the waiting sign-in as it was.
    /// </summary>
    public async Task<string> CompleteSignInAsync(string? code, string? state, string? issuer, string? error, CancellationToken ct)
    {
        Pending pending;
        lock (_lock)
        {
            if (_pending is null || state is null
                || !CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(state), Encoding.UTF8.GetBytes(_pending.State)))
                throw new CoordinatorLinkException("This sign-in is unknown or was already used: start it again from the studio.");
            pending = _pending;
            _pending = null;
        }
        if (_time.GetUtcNow() >= pending.Expires)
            throw new CoordinatorLinkException("This sign-in took too long: start it again from the studio.");
        if (error is not null) throw SignOut($"The identity provider did not sign you in: {error}.");
        var discovery = await DiscoverAsync(ct);
        // RFC 9207: an answer that names an issuer must name ours, or it comes from another provider.
        if (issuer is not null && !SameIssuer(issuer, discovery.Issuer))
            throw SignOut("The answer names another identity provider than the coordinator's: sign in again.");
        if (string.IsNullOrEmpty(code)) throw SignOut("The identity provider sent no code: sign in again.");

        var tokens = await RequestTokensAsync(discovery, new Dictionary<string, string>
        {
            ["grant_type"] = "authorization_code",
            ["code"] = code,
            ["redirect_uri"] = pending.RedirectUri,
            ["client_id"] = discovery.ClientId,
            ["code_verifier"] = pending.Verifier,
        }, ct) ?? throw SignOut("The identity provider refused the code: sign in again.");
        return await SignedInAsync(tokens, ct);
    }

    /// <summary>
    /// Signs in with the key the link was made with (the state reads <c>signing-in</c> while it goes on): the key for a token at the coordinator's own issuer, then who that is.
    /// A refusal signs the person out with the coordinator's reason.
    /// </summary>
    public async Task<string> SignInWithKeyAsync(CancellationToken ct)
    {
        if (!ByKey) throw new CoordinatorLinkException("This studio was started with no key: sign in through the browser.");
        lock (_lock) _keySigningIn = true;
        try
        {
            await _renewal.WaitAsync(ct);
            Tokens tokens;
            try { tokens = await ExchangeKeyAsync(await DiscoverAsync(ct), ct); }
            finally { _renewal.Release(); }
            return await SignedInAsync(tokens, ct);
        }
        finally
        {
            lock (_lock) _keySigningIn = false;
        }
    }

    /// <summary>
    /// Reaches the coordinator as a sign-in would, through its metadata and its provider's discovery, with the checks a sign-in makes
    /// (contract, address, the way people sign in), and signs nobody in.
    /// </summary>
    public async Task CheckAsync(CancellationToken ct) => await DiscoverAsync(ct);

    /// <summary>Keeps the tokens and asks the coordinator who they name: a coordinator that refuses the person signs them out.</summary>
    private async Task<string> SignedInAsync(Tokens tokens, CancellationToken ct)
    {
        lock (_lock)
        {
            _tokens = tokens;
            _reason = null;
            _me = null;
        }

        using var response = await SendAsync(HttpMethod.Get, CoordinatorApi.Me, ct: ct);
        if (!response.IsSuccessStatusCode)
            throw SignOut($"{Url} refused this person ({(int)response.StatusCode}).");
        var me = await response.Content.ReadFromJsonAsync<CoordinatorMe>(JsonSerializerOptions.Web, ct);
        lock (_lock) _me = me;
        return me?.Email ?? me?.Name ?? "a person the coordinator does not name";
    }

    /// <summary>
    /// The catalog read last. It stays after a sign-out, so a brick card already open still composes and
    /// saves; only recognising a brick and sampling one need the coordinator.
    /// </summary>
    public BrickCatalogView? Catalog
    {
        get { lock (_lock) return _catalog; }
    }

    private bool IsSignedIn
    {
        get { lock (_lock) return _tokens is not null; }
    }

    /// <summary>The coordinator's catalog, read again when a person is signed in; the last one read otherwise.</summary>
    public async Task<BrickCatalogView?> RefreshCatalogAsync(CancellationToken ct)
    {
        if (!IsSignedIn)
        {
            await ProbeAsync(ct);
            return Catalog;
        }
        using var response = await SendAsync(HttpMethod.Get, CoordinatorApi.Catalog, ct: ct);
        if (!response.IsSuccessStatusCode)
            throw new CoordinatorLinkException($"{Url} did not give its catalog: {await ErrorOf(response, ct)}");
        var catalog = await response.Content.ReadFromJsonAsync<BrickCatalogView>(JsonSerializerOptions.Web, ct);
        lock (_lock) _catalog = catalog;
        return catalog;
    }

    /// <summary>
    /// The catalog read last when it holds every brick <paramref name="keys"/> names; read again otherwise, once, so a brick a node
    /// announced since is found and one no node offers is still missing after it. A host that holds the link for long reads it so
    /// before it judges a reference: no brick is refused for a catalog that is only old.
    /// </summary>
    public async Task<BrickCatalogView?> CatalogHoldingAsync(IEnumerable<string> keys, CancellationToken ct)
    {
        var catalog = Catalog;
        return keys.All(key => catalog?.Bricks.Any(b => b.Key == key) == true) ? catalog : await RefreshCatalogAsync(ct);
    }

    /// <summary>
    /// Why <paramref name="yaml"/> is not sent to a coordinator: the places of the job that spell a credential out as a value, never
    /// the value, and what to write instead; null when it holds none. A library is shared and keeps its history, so a published
    /// credential cannot be taken back. Judged by <see cref="JobSecrets"/>, best-effort in both directions, as a brick's own refusal is.
    /// </summary>
    public static string? SecretsRefusal(string yaml)
    {
        var at = JobSecrets.Literals(yaml);
        if (at.Count == 0) return null;
        const int Named = 8;
        var places = string.Join(", ", at.Take(Named)) + (at.Count > Named ? $" and {at.Count - Named} more" : "");
        return $"{places}: a library is shared and its history is kept, so a credential published there cannot be taken back. {NodeBricks.UseAReference}";
    }

    /// <summary>
    /// What each top-level branch of <paramref name="job"/> is, by alias, as the coordinator decides; null
    /// when nobody is signed in or the coordinator does not answer, and the job then opens with no brick.
    /// </summary>
    public async Task<IReadOnlyDictionary<string, Recognition>?> RecognizeAsync(string job, CancellationToken ct)
    {
        if (!IsSignedIn) return null;
        try
        {
            var body = JsonSerializer.SerializeToUtf8Bytes(new RecognizeRequest(job), JsonSerializerOptions.Web);
            using var response = await SendAsync(HttpMethod.Post, CoordinatorApi.Recognize, body, ct: ct);
            if (!response.IsSuccessStatusCode) return null;
            return (await response.Content.ReadFromJsonAsync<RecognizeResponse>(JsonSerializerOptions.Web, ct))?.Branches;
        }
        catch (Exception ex) when (ex is CoordinatorLinkException or HttpRequestException or JsonException
                                   || ex is OperationCanceledException && !ct.IsCancellationRequested)
        {
            return null;
        }
    }

    /// <summary>
    /// What the coordinator's nodes would do with the edges of <paramref name="job"/> now, as it words it: the judgment a launch would
    /// make, kept nowhere. An answer this studio cannot read is a named failure, never an answer that says nothing is wrong.
    /// </summary>
    public async Task<EdgeProtectionsResponse> EdgeProtectionsAsync(string job, CancellationToken ct)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(new EdgeProtectionsRequest(job), JsonSerializerOptions.Web);
        using var response = await SendAsync(HttpMethod.Post, CoordinatorApi.EdgeProtections, body, ct: ct);
        if (!response.IsSuccessStatusCode)
            throw new CoordinatorLinkException($"{Url} did not judge the job's edges: {await ErrorOf(response, ct)}");
        try
        {
            var answer = await response.Content.ReadFromJsonAsync<EdgeProtectionsResponse>(JsonSerializerOptions.Web, ct);
            if (answer?.EdgeProtections is { } edges && edges.All(e => e is not null)) return answer;
        }
        catch (JsonException) { }
        throw new CoordinatorLinkException($"{Url} sent a judgment of the job's edges that this studio cannot read.");
    }

    /// <summary>
    /// A source brick's first <paramref name="rows"/> rows as Arrow IPC, read by its node, with the <paramref name="parameters"/> chosen for
    /// the brick (name to value) and its defaults for the rest. The studio judges none of them here: the node does.
    /// </summary>
    public async Task<byte[]> SampleAsync(string node, string id, int rows, CancellationToken ct, IReadOnlyDictionary<string, string>? parameters = null)
    {
        using var response = await SendAsync(HttpMethod.Post, $"{CoordinatorApi.Sample(node, id)}?rows={rows}", ReadBody(parameters), ct: ct);
        if (!response.IsSuccessStatusCode || response.Content.Headers.ContentType?.MediaType != "application/vnd.apache.arrow.stream")
            throw new CoordinatorLinkException($"{node}/{id} sent no sample: {await ErrorOf(response, ct)}", answered: true);
        return await response.Content.ReadAsByteArrayAsync(ct);
    }

    /// <summary>
    /// A brick's first rows and the types they have, read by its node when a person looks at the brick, with the
    /// <paramref name="parameters"/> chosen for it (name to value) and its defaults for the rest.
    /// </summary>
    public async Task<BrickPreviewView> PreviewAsync(string node, string id, CancellationToken ct, IReadOnlyDictionary<string, string>? parameters = null)
    {
        using var response = await SendAsync(HttpMethod.Post, CoordinatorApi.Preview(node, id), ReadBody(parameters), ct: ct);
        if (!response.IsSuccessStatusCode)
            throw new CoordinatorLinkException($"{node}/{id} sent no preview: {await ErrorOf(response, ct)}");
        return await response.Content.ReadFromJsonAsync<BrickPreviewView>(JsonSerializerOptions.Web, ct)
            ?? throw new CoordinatorLinkException($"{node}/{id} sent no preview.");
    }

    /// <summary>The body of a brick's read: the chosen values, or none when there are none.</summary>
    private static byte[]? ReadBody(IReadOnlyDictionary<string, string>? parameters) =>
        parameters is { Count: > 0 } ? JsonSerializer.SerializeToUtf8Bytes(new BrickReadRequest(parameters), JsonSerializerOptions.Web) : null;

    /// <summary>The pipelines of the coordinator's library, each with the version of its job.</summary>
    public async Task<IReadOnlyList<LibraryItem>> LibraryAsync(CancellationToken ct)
    {
        using var response = await SendAsync(HttpMethod.Get, CoordinatorApi.LibraryList, ct: ct);
        if (!response.IsSuccessStatusCode)
            throw new CoordinatorLinkException($"{Url} did not give its library: {await ErrorOf(response, ct)}");
        return await response.Content.ReadFromJsonAsync<LibraryItem[]>(JsonSerializerOptions.Web, ct) ?? [];
    }

    /// <summary>A library pipeline's job and the version it is at; null when the library holds no such pipeline.</summary>
    public async Task<LibraryJob?> LibraryJobAsync(string id, CancellationToken ct)
    {
        if (!CoordinatorApi.IsPipelineId(id)) throw new CoordinatorLinkException($"'{id}' is not a pipeline id: lowercase letters, digits and '-'.");
        using var response = await SendAsync(HttpMethod.Get, CoordinatorApi.Library(id), ct: ct);
        if (response.StatusCode == HttpStatusCode.NotFound) return null;
        if (!response.IsSuccessStatusCode)
            throw new CoordinatorLinkException($"{Url} did not give '{id}': {await ErrorOf(response, ct)}");
        return await response.Content.ReadFromJsonAsync<LibraryJob>(JsonSerializerOptions.Web, ct);
    }

    /// <summary>
    /// Saves <paramref name="yaml"/> into the coordinator's library as <paramref name="id"/>:
    /// only while absent when <paramref name="ifMatch"/> is null, else only over that commit of its job.
    /// Returns the outcome, the conflict (412) with the commit in place, or the refusal (422) of the
    /// coordinator's check with its report: nothing was saved then. It sends no binding: a reference names its node and
    /// its brick.
    /// </summary>
    public async Task<(LibrarySaved? Saved, LibraryConflict? Conflict, LibraryRefused? Refused)> PublishAsync(
        string id, string yaml, string? message, string? ifMatch, CancellationToken ct)
    {
        if (!CoordinatorApi.IsPipelineId(id)) throw new CoordinatorLinkException($"'{id}' is not a pipeline id: lowercase letters, digits and '-'.");
        var body = JsonSerializer.SerializeToUtf8Bytes(new LibrarySave(yaml, message), JsonSerializerOptions.Web);
        var headers = ifMatch is null
            ? new Dictionary<string, string> { ["If-None-Match"] = "*" }
            : new Dictionary<string, string> { ["If-Match"] = $"\"{ifMatch}\"" };
        using var response = await SendAsync(HttpMethod.Put, CoordinatorApi.Library(id), body, headers: headers, ct: ct);
        if (response.StatusCode == HttpStatusCode.PreconditionFailed)
            return (null, await response.Content.ReadFromJsonAsync<LibraryConflict>(JsonSerializerOptions.Web, ct), null);
        if (response.StatusCode == HttpStatusCode.UnprocessableEntity)
            return (null, null, await response.Content.ReadFromJsonAsync<LibraryRefused>(JsonSerializerOptions.Web, ct));
        if (!response.IsSuccessStatusCode)
            throw new CoordinatorLinkException($"{Url} did not save '{id}': {await ErrorOf(response, ct)}");
        return (await response.Content.ReadFromJsonAsync<LibrarySaved>(JsonSerializerOptions.Web, ct), null, null);
    }

    /// <summary>Why the coordinator refused: its <c>error</c>, or its status.</summary>
    private static async Task<string> ErrorOf(HttpResponseMessage response, CancellationToken ct)
    {
        try
        {
            if (JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct)).RootElement.TryGetProperty("error", out var error)
                && error.GetString() is { Length: > 0 } text)
                return text;
        }
        catch (JsonException) { }
        return $"{(int)response.StatusCode} {response.ReasonPhrase}";
    }

    /// <summary>Forgets the tokens: the person signs in again to reach the coordinator.</summary>
    public void SignOutNow()
    {
        lock (_lock)
        {
            _tokens = null;
            _me = null;
            _pending = null;
            _reason = null;
        }
    }

    /// <summary>
    /// A request to the coordinator's <paramref name="path"/>, as the person signed in. A 401 renews the
    /// access token once and sends again once; a second 401 signs the person out. A redirect is
    /// returned as it came, never followed.
    /// </summary>
    public async Task<HttpResponseMessage> SendAsync(HttpMethod method, string path, byte[]? body = null, string contentType = "application/json",
        IReadOnlyDictionary<string, string>? headers = null, CancellationToken ct = default)
    {
        if (!path.StartsWith(CoordinatorApi.Prefix + "/", StringComparison.Ordinal))
            throw new ArgumentException($"'{path}' is not a route of the coordinator's API.", nameof(path));
        var uri = new Uri(_origin, path);
        if (uri.GetLeftPart(UriPartial.Authority) != _origin.GetLeftPart(UriPartial.Authority))
            throw new ArgumentException($"'{path}' leaves the coordinator's origin.", nameof(path));

        for (var attempt = 0; ; attempt++)
        {
            var token = await AccessTokenAsync(fresh: attempt > 0, ct);
            using var request = new HttpRequestMessage(method, uri);
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
            request.Headers.Add(CoordinatorApi.CsrfHeader, "1");
            foreach (var (name, value) in headers ?? new Dictionary<string, string>()) request.Headers.TryAddWithoutValidation(name, value);
            if (body is not null)
            {
                request.Content = new ByteArrayContent(body);
                request.Content.Headers.ContentType = MediaTypeHeaderValue.Parse(contentType);
            }
            var response = await ExchangeAsync(() => _http.SendAsync(request, ct), Url, ct);
            if (response.StatusCode != HttpStatusCode.Unauthorized) return response;
            response.Dispose();
            if (attempt > 0)
            {
                // A key that was just exchanged and is refused before it has named anyone opened a session for no person: the
                // coordinator issues a node's or a runner's key a token of their own kind, which no person's page accepts.
                bool unnamed;
                lock (_lock) unnamed = ByKey && _me is null;
                throw SignOut(unnamed
                    ? $"{Url} took this key but opens no person's session with it: a key made for a node or a runner does not."
                    : $"{Url} no longer accepts this session: sign in again.");
            }
        }
    }

    private async Task<string> AccessTokenAsync(bool fresh, CancellationToken ct)
    {
        await _renewal.WaitAsync(ct);
        try
        {
            Tokens tokens;
            lock (_lock) tokens = _tokens ?? throw new CoordinatorLinkException(_reason ?? $"Nobody is signed in to {Url}: use the \"{(ByKey ? "Sign in with the key" : "Sign in")}\" button at the top of the studio.");
            if (!fresh && _time.GetUtcNow() < tokens.Expires - Margin) return tokens.Access;
            if (ByKey)
            {
                var exchanged = await ExchangeKeyAsync(await DiscoverAsync(ct), ct);
                lock (_lock) _tokens = exchanged;
                return exchanged.Access;
            }
            if (tokens.Refresh is null) throw SignOut("The session has ended: sign in again.");

            var discovery = await DiscoverAsync(ct);
            var renewed = await RequestTokensAsync(discovery, new Dictionary<string, string>
            {
                ["grant_type"] = "refresh_token",
                ["refresh_token"] = tokens.Refresh,
                ["client_id"] = discovery.ClientId,
            }, ct) ?? throw SignOut("The identity provider no longer renews this session: sign in again.");
            // A provider that rotates refresh tokens sends a new one; the one spent is never sent again.
            lock (_lock) _tokens = renewed with { Refresh = renewed.Refresh ?? tokens.Refresh };
            return renewed.Access;
        }
        finally
        {
            _renewal.Release();
        }
    }

    /// <summary>Tokens from the provider's token endpoint, or null when it refuses the grant.</summary>
    private async Task<Tokens?> RequestTokensAsync(Discovery discovery, Dictionary<string, string> form, CancellationToken ct)
    {
        using var response = await ExchangeAsync(() => _http.PostAsync(discovery.TokenEndpoint, new FormUrlEncodedContent(form), ct), "The identity provider", ct);
        if (response.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Unauthorized) return null;
        if (!response.IsSuccessStatusCode)
            throw new CoordinatorLinkException($"The identity provider's token endpoint answered {(int)response.StatusCode}.");
        var answer = await response.Content.ReadFromJsonAsync<TokenResponse>(ct);
        if (answer?.AccessToken is not { Length: > 0 } access)
            throw new CoordinatorLinkException("The identity provider sent no access token.");
        return new Tokens(access, answer.RefreshToken, _time.GetUtcNow().AddSeconds(Math.Max(answer.ExpiresIn ?? 300, 0)));
    }

    /// <summary>
    /// The key for a token, at the token endpoint of the coordinator's own issuer: client credentials, the key as the client secret,
    /// under the client id it names. A refusal signs the person out with the reason the coordinator gives, never with the key.
    /// </summary>
    private async Task<Tokens> ExchangeKeyAsync(Discovery discovery, CancellationToken ct)
    {
        var response = await ExchangeAsync(() => _http.PostAsync(discovery.TokenEndpoint, new FormUrlEncodedContent(new Dictionary<string, string>
        {
            ["grant_type"] = "client_credentials",
            ["client_id"] = _keyClientId!,
            ["client_secret"] = _key!,
        }), ct), Url, ct);
        using (response)
        {
            if (response.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Unauthorized or HttpStatusCode.TooManyRequests)
            {
                TokenError? refusal = null;
                try { refusal = await response.Content.ReadFromJsonAsync<TokenError>(ct); }
                catch (JsonException) { }
                throw SignOut(refusal?.Description is null && refusal?.Error == "invalid_client"
                    ? $"{Url} opens no identity with this key: it is unknown to that coordinator, revoked or expired, and the coordinator does not say which."
                    : $"{Url} refused this studio's key: {refusal?.Description ?? refusal?.Error ?? $"{(int)response.StatusCode} {response.ReasonPhrase}"}");
            }
            if (!response.IsSuccessStatusCode)
                throw new CoordinatorLinkException($"{Url}'s token endpoint answered {(int)response.StatusCode}.");
            var answer = await response.Content.ReadFromJsonAsync<TokenResponse>(ct);
            if (answer?.AccessToken is not { Length: > 0 } access)
                throw new CoordinatorLinkException($"{Url} sent no access token for the key.");
            return new Tokens(access, null, _time.GetUtcNow().AddSeconds(Math.Max(answer.ExpiresIn ?? 300, 0)));
        }
    }

    private async Task<Discovery> DiscoverAsync(CancellationToken ct)
    {
        lock (_lock)
        {
            if (_discovery is not null) return _discovery;
        }
        var metadata = await GetJsonAsync<ResourceMetadata>(new Uri(_origin, CoordinatorApi.Metadata).ToString(), Url, ct);
        if (metadata.DtpipeContract != CoordinatorApi.Contract)
            throw new CoordinatorLinkException(
                $"{Url} speaks contract {metadata.DtpipeContract} of the studio's API, this dtpipe contract {CoordinatorApi.Contract}: update the older of the two.");
        if (!SameIssuer(metadata.Resource ?? "", Url))
            throw new CoordinatorLinkException($"{Url} names itself {metadata.Resource}: open the studio with that address.");
        if (string.IsNullOrEmpty(metadata.StudioClientId))
            throw new CoordinatorLinkException($"{Url} accepts no studio: its administrator sets Coordinator:Studio:ClientId.");
        if (ByKey)
        {
            var keyDiscovery = await DiscoverKeyIssuerAsync(metadata, ct);
            lock (_lock) _discovery = keyDiscovery;
            return keyDiscovery;
        }
        if (metadata.Auth is { } ways && !ways.Contains(PersonAuth.Idp))
            throw new CoordinatorLinkException($"{Url} signs people in with a key only: start the studio with --key.");
        var issuer = metadata.AuthorizationServers?.FirstOrDefault()
            ?? throw new CoordinatorLinkException($"{Url} names no identity provider.");
        if (!Uri.TryCreate(issuer, UriKind.Absolute, out var issuerUri) || issuerUri.Scheme is not ("http" or "https"))
            throw new CoordinatorLinkException($"{Url} names '{issuer}' as its identity provider, which is no address.");
        // No downgrade: a coordinator reached over HTTPS signs people in over HTTPS only.
        if (_origin.Scheme == "https" && issuerUri.Scheme != "https")
            throw new CoordinatorLinkException($"{Url} is reached over HTTPS but names an identity provider over HTTP: refused.");

        var configuration = await GetJsonAsync<OpenIdConfiguration>(issuer.TrimEnd('/') + "/.well-known/openid-configuration", issuer, ct);
        // RFC 8414, section 3.3: the document must be the issuer's own. A trailing slash is the only difference allowed.
        if (configuration.Issuer is null || !SameIssuer(configuration.Issuer, issuer))
            throw new CoordinatorLinkException($"The identity provider at {issuer} names itself {configuration.Issuer}: refused.");
        foreach (var endpoint in new[] { configuration.AuthorizationEndpoint, configuration.TokenEndpoint })
        {
            if (!Uri.TryCreate(endpoint, UriKind.Absolute, out var uri) || (issuerUri.Scheme == "https" && uri.Scheme != "https"))
                throw new CoordinatorLinkException($"The identity provider at {issuer} gives an endpoint that is no address over {issuerUri.Scheme}: '{endpoint}'.");
        }
        var discovery = new Discovery(configuration.Issuer, configuration.AuthorizationEndpoint!, configuration.TokenEndpoint!, metadata.StudioClientId);
        lock (_lock) _discovery = discovery;
        return discovery;
    }

    /// <summary>
    /// The issuer a key is exchanged at: the authorization server that is the coordinator's own address, whose discovery document names
    /// itself and a token endpoint on that same origin, so the key goes to the coordinator and nowhere else, never over a downgrade.
    /// </summary>
    private async Task<Discovery> DiscoverKeyIssuerAsync(ResourceMetadata metadata, CancellationToken ct)
    {
        if (metadata.Auth?.Contains(PersonAuth.Key) != true)
            throw new CoordinatorLinkException(
                $"{Url} signs nobody in with a key: its administrator sets Coordinator:PublicUrl (https, or http with Coordinator:Auth:AllowHttpKeys) and leaves Coordinator:Auth:PersonKeys on, or the studio signs in without --key.");
        var issuer = metadata.AuthorizationServers?.FirstOrDefault(s => SameIssuer(s, Url))
            ?? throw new CoordinatorLinkException($"{Url} names no issuer at its own address to exchange a key at.");
        var configuration = await GetJsonAsync<OpenIdConfiguration>(issuer.TrimEnd('/') + "/.well-known/openid-configuration", issuer, ct);
        if (configuration.Issuer is null || !SameIssuer(configuration.Issuer, issuer))
            throw new CoordinatorLinkException($"The issuer at {issuer} names itself {configuration.Issuer}: refused.");
        if (!Uri.TryCreate(configuration.TokenEndpoint, UriKind.Absolute, out var endpoint)
            || endpoint.GetLeftPart(UriPartial.Authority) != _origin.GetLeftPart(UriPartial.Authority))
            throw new CoordinatorLinkException($"The issuer at {issuer} gives a token endpoint off the coordinator's origin: '{configuration.TokenEndpoint}'. The key is not sent there.");
        return new Discovery(configuration.Issuer, "", configuration.TokenEndpoint!, metadata.StudioClientId!);
    }

    private async Task<T> GetJsonAsync<T>(string url, string who, CancellationToken ct)
    {
        var response = await ExchangeAsync(() => _http.GetAsync(url, ct), who, ct);
        using (response)
        {
            if (!response.IsSuccessStatusCode)
                throw new CoordinatorLinkException($"{url} answered {(int)response.StatusCode}: {who} is not one this studio can sign in to.");
            try
            {
                return await response.Content.ReadFromJsonAsync<T>(ct) ?? throw new JsonException("empty");
            }
            catch (JsonException)
            {
                throw new CoordinatorLinkException($"{url} is not the document this studio reads.");
            }
        }
    }

    /// <summary>
    /// One exchange with the coordinator or its provider. An answer of any status proves the way is open and clears
    /// <c>Unreachable</c>; none (refused, unresolved, timed out) is a transport failure: it is kept for the status and thrown
    /// as a <see cref="CoordinatorLinkException"/> that says who did not answer, never as an error of what was asked.
    /// A cancellation the caller asked for passes through.
    /// </summary>
    private async Task<HttpResponseMessage> ExchangeAsync(Func<Task<HttpResponseMessage>> send, string who, CancellationToken ct)
    {
        try
        {
            var response = await send();
            lock (_lock) _unreachable = null;
            return response;
        }
        catch (Exception ex) when (ex is HttpRequestException || ex is OperationCanceledException && !ct.IsCancellationRequested)
        {
            var message = $"{who} does not answer: {(ex is HttpRequestException ? ex.Message : "no answer in time")}";
            lock (_lock) _unreachable = message;
            throw new CoordinatorLinkException(message);
        }
    }

    /// <summary>
    /// Whether the coordinator answers, asked with the one document a sign-in reads first and bounded by
    /// <see cref="ProbeBound"/>; the answer is the status's <c>Unreachable</c>. Nothing is signed in or out, and no token is sent.
    /// </summary>
    public async Task ProbeAsync(CancellationToken ct)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bound.CancelAfter(ProbeBound);
        try { await GetJsonAsync<ResourceMetadata>(new Uri(_origin, CoordinatorApi.Metadata).ToString(), Url, bound.Token); }
        catch (CoordinatorLinkException) { }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            lock (_lock) _unreachable = $"{Url} does not answer: no answer in time";
        }
    }

    /// <summary>Forgets the tokens and keeps why, for the page; returns the exception to throw.</summary>
    private CoordinatorLinkException SignOut(string reason)
    {
        lock (_lock)
        {
            _tokens = null;
            _me = null;
            _reason = reason;
        }
        return new CoordinatorLinkException(reason);
    }

    private static bool SameIssuer(string a, string b) => string.Equals(a.TrimEnd('/'), b.TrimEnd('/'), StringComparison.Ordinal);

    private static string Base64Url(byte[] bytes) => Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    public void Dispose()
    {
        _http.Dispose();
        _renewal.Dispose();
    }
}
