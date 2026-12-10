using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using System.Collections.Concurrent;
using DtPipe.Cli;
using DtPipe.Cli.Mcp;
using DtPipe.Cli.Split;
using DtPipe.Cli.Studio;
using DtPipe.Core.Abstractions;
using DtPipe.DryRun;

namespace DtPipe.Tests.Unit.Cli;

internal sealed class ManualTime : TimeProvider
{
    public DateTimeOffset Now { get; set; } = new(2026, 10, 8, 12, 0, 0, TimeSpan.Zero);
    public override DateTimeOffset GetUtcNow() => Now;
}

/// <summary>
/// A provider that signs "ann" in at once, and a coordinator that accepts the provider's latest access
/// token and offers one source brick and one sink brick, built on the records the real coordinator writes.
/// With <see cref="Key"/> the coordinator is also an issuer at its own address that exchanges that key for
/// an access token, as the real one does for a person verified by a key.
/// </summary>
internal sealed class StudioFakes : IAsyncDisposable
{
    public string IdpUrl = "", CoordinatorUrl = "";
    public int Contract = CoordinatorApi.Contract;
    public string? IssuerAnswered;
    public int ExpiresIn = 600;
    public bool RefuseRefresh, RotateRefresh = true;
    public int Refreshes, MeCalls;
    public string? ValidAccess, LastCsrf;
    public readonly List<string> IdpPaths = [];
    public Dictionary<string, Recognition> Answers = [];
    public string? Recognized;
    /// <summary>What the coordinator says of a job's edges, the job it was asked about last, and the status it answers with.</summary>
    public EdgeProtectionsResponse EdgeJudgment = new(true, null, []);
    public string? Judged;
    public int EdgeJudgments, EdgeStatus = 200;
    public int SampleRows, PreviewCalls, SampleCalls;
    /// <summary>The status a brick's sample answers with: anything but 200 sends the error a coordinator gives for a node that did not answer.</summary>
    public int SampleStatus = 200;
    /// <summary>The body of the last preview and of the last sample asked of a brick: empty when the request had none.</summary>
    public string PreviewBody = "", SampleBody = "";
    public readonly Dictionary<string, (string Yaml, string Commit)> Library = [];
    public string? LastSaveBody;
    /// <summary>Held while a library save is answered: <c>SaveReached</c> says the save arrived, <c>SaveGate</c> lets it end.</summary>
    public TaskCompletionSource? SaveGate;
    public readonly TaskCompletionSource SaveReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    /// <summary>Held while the library's list is answered: <c>ListReached</c> says the read arrived, <c>ListGate</c> lets it end.</summary>
    public TaskCompletionSource? ListGate;
    public readonly TaskCompletionSource ListReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public LibraryRefused? Refusal;
    public bool Deployed;
    public int Commits;
    public string? Key;
    public IReadOnlyList<string>? Auth;
    public string? KeyTokenEndpoint;
    public bool RefuseKey;
    public int KeyExchanges;
    public Dictionary<string, string>? LastKeyForm;

    public const string SourceKey = "n1/orders", SinkKey = "n1/archive";

    /// <summary>What the catalog says the source brick declares; none unless a test sets it before signing in.</summary>
    public IReadOnlyList<ParameterDeclaration>? OrdersParameters;

    /// <summary>Bricks a node announces beside the two above, from the moment a test adds them: a catalog read before misses them.</summary>
    public readonly List<CatalogBrick> Announced = [];

    public BrickCatalogView Catalog => new(
        [new CatalogNode("n1", true, "data", "1.0.0+node")],
        [
            new CatalogBrick(SourceKey, "n1", "orders", StepKinds.Source, "Orders", "", "aaaaaaaaaaaa", true, OrdersParameters),
            new CatalogBrick(SinkKey, "n1", "archive", StepKinds.Sink, "Archive", "", "bbbbbbbbbbbb", true),
            .. Announced,
        ]);

    /// <summary>Rows <c>id</c> 1..n, as an Arrow IPC stream written by Apache.Arrow.</summary>
    public static byte[] Arrow(int rows)
    {
        var ids = new Int64Array.Builder();
        for (var i = 1; i <= rows; i++) ids.Append(i);
        var schema = new Schema.Builder().Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false)).Build();
        using var batch = new RecordBatch(schema, [ids.Build()], rows);
        using var stream = new MemoryStream();
        using (var writer = new ArrowStreamWriter(stream, schema))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        return stream.ToArray();
    }
    private string? _challenge, _redirect, _refresh;
    private int _issued;
    private WebApplication? _idp, _coordinator;

    public async Task StartAsync()
    {
        (_idp, IdpUrl) = await ServeAsync(IdpAsync);
        (_coordinator, CoordinatorUrl) = await ServeAsync(CoordinatorAsync);
    }

    private static async Task<(WebApplication, string)> ServeAsync(RequestDelegate handler)
    {
        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions { ContentRootPath = AppContext.BaseDirectory });
        builder.WebHost.UseKestrelCore().ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        var app = builder.Build();
        app.Run(handler);
        await app.StartAsync();
        return (app, app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First());
    }

    private async Task IdpAsync(HttpContext context)
    {
        var path = context.Request.Path.Value!;
        IdpPaths.Add(path);
        switch (path)
        {
            case "/.well-known/openid-configuration":
                await context.Response.WriteAsJsonAsync(new Dictionary<string, string>
                {
                    ["issuer"] = IssuerAnswered ?? IdpUrl + "/",
                    ["authorization_endpoint"] = IdpUrl + "/authorize",
                    ["token_endpoint"] = IdpUrl + "/token",
                });
                break;
            case "/authorize":
                var query = context.Request.Query;
                _challenge = query["code_challenge"];
                _redirect = query["redirect_uri"];
                var ok = query["client_id"] == "studio" && query["code_challenge_method"] == "S256" && query["scope"].ToString().Contains("offline_access");
                context.Response.Redirect($"{_redirect}?code={(ok ? "code-1" : "refused")}&state={Uri.EscapeDataString(query["state"]!)}&iss={Uri.EscapeDataString(IdpUrl + "/")}");
                break;
            case "/token":
                var form = await context.Request.ReadFormAsync();
                var granted = form["grant_type"].ToString() switch
                {
                    "authorization_code" => form["code"] == "code-1" && form["redirect_uri"] == _redirect && form["client_id"] == "studio"
                        && Convert.ToBase64String(SHA256.HashData(Encoding.ASCII.GetBytes(form["code_verifier"]!))).TrimEnd('=').Replace('+', '-').Replace('/', '_') == _challenge,
                    "refresh_token" => !RefuseRefresh && form["refresh_token"] == _refresh && ++Refreshes > 0,
                    _ => false,
                };
                if (!granted)
                {
                    context.Response.StatusCode = 400;
                    await context.Response.WriteAsJsonAsync(new { error = "invalid_grant" });
                    return;
                }
                var access = $"access-{++_issued}";
                var refresh = _refresh is null || RotateRefresh ? $"refresh-{_issued}" : null;
                ValidAccess = access;
                _refresh = refresh ?? _refresh;
                await context.Response.WriteAsJsonAsync(new Dictionary<string, object?>
                {
                    ["access_token"] = access, ["refresh_token"] = refresh, ["expires_in"] = ExpiresIn, ["token_type"] = "Bearer",
                });
                break;
            default:
                context.Response.StatusCode = 404;
                break;
        }
    }

    private async Task CoordinatorAsync(HttpContext context)
    {
        switch (context.Request.Path.Value)
        {
            case CoordinatorApi.Metadata:
                await context.Response.WriteAsJsonAsync(new ResourceMetadata(
                    CoordinatorUrl, Key is null ? [IdpUrl] : [IdpUrl, CoordinatorUrl], ["header"], Contract, "studio", Auth));
                break;
            case "/.well-known/openid-configuration" when Key is not null:
                await context.Response.WriteAsJsonAsync(new Dictionary<string, string>
                {
                    ["issuer"] = CoordinatorUrl,
                    ["token_endpoint"] = KeyTokenEndpoint ?? CoordinatorUrl + "/connect/token",
                });
                break;
            case "/connect/token" when Key is not null:
                var form = await context.Request.ReadFormAsync();
                LastKeyForm = form.ToDictionary(f => f.Key, f => f.Value.ToString());
                KeyExchanges++;
                if (RefuseKey || form["grant_type"] != "client_credentials" || form["client_secret"] != Key
                    || form["client_id"] != CoordinatorApi.ClientIdOfKey(Key))
                {
                    context.Response.StatusCode = 400;
                    await context.Response.WriteAsJsonAsync(new { error = "invalid_client", error_description = "The client is not known, or its key does not open it." });
                    return;
                }
                ValidAccess = $"key-access-{KeyExchanges}";
                await context.Response.WriteAsJsonAsync(new Dictionary<string, object?>
                {
                    ["access_token"] = ValidAccess, ["expires_in"] = ExpiresIn, ["token_type"] = "Bearer",
                });
                break;
            case "/api/me":
                MeCalls++;
                LastCsrf = context.Request.Headers[CoordinatorApi.CsrfHeader];
                if (context.Request.Headers.Authorization != $"Bearer {ValidAccess}")
                {
                    context.Response.StatusCode = 401;
                    return;
                }
                await context.Response.WriteAsJsonAsync(new CoordinatorMe("ann", "ann@x.test", ["designer", "reader"]), JsonSerializerOptions.Web);
                break;
            case "/api/catalog":
                await context.Response.WriteAsJsonAsync(Catalog, JsonSerializerOptions.Web);
                break;
            case "/api/bricks/recognize":
                Recognized = (await context.Request.ReadFromJsonAsync<RecognizeRequest>(JsonSerializerOptions.Web))!.Job;
                await context.Response.WriteAsJsonAsync(new RecognizeResponse(Answers), JsonSerializerOptions.Web);
                break;
            case "/api/edges/protections":
                EdgeJudgments++;
                Judged = (await context.Request.ReadFromJsonAsync<EdgeProtectionsRequest>(JsonSerializerOptions.Web))!.Job;
                context.Response.StatusCode = EdgeStatus;
                await context.Response.WriteAsJsonAsync(EdgeJudgment, JsonSerializerOptions.Web);
                break;
            case "/api/bricks/n1/orders/preview":
                PreviewCalls++;
                PreviewBody = await new StreamReader(context.Request.Body).ReadToEndAsync();
                await context.Response.WriteAsJsonAsync(new BrickPreviewView("id\n1\n", [new CatalogColumn("id", "BIGINT", false)]), JsonSerializerOptions.Web);
                break;
            case "/api/bricks/n1/orders/sample":
                SampleCalls++;
                SampleRows = int.Parse(context.Request.Query["rows"]!);
                SampleBody = await new StreamReader(context.Request.Body).ReadToEndAsync();
                if (SampleStatus != 200)
                {
                    context.Response.StatusCode = SampleStatus;
                    await context.Response.WriteAsJsonAsync(new { error = "n1 did not answer within 40s." });
                    return;
                }
                context.Response.ContentType = "application/vnd.apache.arrow.stream";
                await context.Response.Body.WriteAsync(Arrow(Math.Min(SampleRows, 3)));
                break;
            case CoordinatorApi.Prefix + CoordinatorApi.LibraryListRoute:
                ListReached.TrySetResult();
                if (ListGate is not null) await ListGate.Task;
                await context.Response.WriteAsJsonAsync(
                    Library.Select(p => new LibraryItem(p.Key, null, p.Value.Commit)).ToArray(), JsonSerializerOptions.Web);
                break;
            case { } library when library.StartsWith("/api/library/", StringComparison.Ordinal) && context.Request.Method == "GET":
                var wanted = library["/api/library/".Length..];
                if (!Library.TryGetValue(wanted, out var held))
                {
                    context.Response.StatusCode = 404;
                    return;
                }
                await context.Response.WriteAsJsonAsync(new LibraryJob(wanted, held.Yaml, held.Commit), JsonSerializerOptions.Web);
                break;
            case { } library when library.StartsWith("/api/library/", StringComparison.Ordinal):
                var id = library["/api/library/".Length..];
                LastSaveBody = await new StreamReader(context.Request.Body).ReadToEndAsync();
                SaveReached.TrySetResult();
                if (SaveGate is not null) await SaveGate.Task;
                var save = JsonSerializer.Deserialize<LibrarySave>(LastSaveBody, JsonSerializerOptions.Web)!;
                if (Refusal is not null)
                {
                    context.Response.StatusCode = 422;
                    await context.Response.WriteAsJsonAsync(Refusal, JsonSerializerOptions.Web);
                    return;
                }
                var exists = Library.TryGetValue(id, out var current);
                var ifMatch = context.Request.Headers.IfMatch.ToString();
                if (context.Request.Headers.IfNoneMatch == "*" && exists || ifMatch.Length > 0 && (!exists || ifMatch.Trim('"') != current.Commit))
                {
                    context.Response.StatusCode = 412;
                    await context.Response.WriteAsJsonAsync(new LibraryConflict("not the version expected", exists ? current.Commit : null), JsonSerializerOptions.Web);
                    return;
                }
                Library[id] = (save.Yaml, $"commit-{Library.Count + Commits++}");
                await context.Response.WriteAsJsonAsync(new LibrarySaved(id, Library[id].Commit, Deployed), JsonSerializerOptions.Web);
                break;
            case "/api/elsewhere":
                context.Response.Redirect(IdpUrl + "/stolen");
                break;
            default:
                context.Response.StatusCode = 404;
                break;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_idp is not null) await _idp.DisposeAsync();
        if (_coordinator is not null) await _coordinator.DisposeAsync();
    }
}

/// <summary>
/// A studio engine that answers what a test sets. <see cref="Run"/> reports through <c>failures</c> and its
/// exception comes back as the outcome's fault, as <see cref="JobRunner"/> returns it.
/// </summary>
internal sealed class FakeStudioEngine : IStudioEngine
{
    public Func<string, int, StudioBindings, CancellationToken, Task<string>> Sample { get; init; } = (_, _, _, _) => Task.FromResult("{}");

    public Func<string, StudioBindings, ConcurrentDictionary<string, string>, CancellationToken, Task<int>> Run { get; init; } =
        (_, _, _, _) => Task.FromResult(0);

    public DebugCutter Cutter { get; } = new([], [], []);

    public Task<string> SampleAsync(string yaml, int rows, StudioBindings bindings, CancellationToken ct) => Sample(yaml, rows, bindings, ct);

    public Task<string> SampleForModelAsync(string yaml, int rows, StudioBindings bindings, CancellationToken ct) => Sample(yaml, rows, bindings, ct);

    public Task<string> DebugSampleAsync(string yaml, int rows, StudioBindings bindings, CancellationToken ct) => Sample(yaml, rows, bindings, ct);

    public async Task<RunOutcome> RunAsync(string yaml, StudioBindings bindings, CancellationToken ct)
    {
        var failures = new ConcurrentDictionary<string, string>();
        var code = 1;
        Exception? fault = null;
        try { code = await Run(yaml, bindings, failures, ct); }
        catch (Exception ex) { fault = ex; }
        return new RunOutcome(code, fault, failures, new Dictionary<string, SampleReport>(), new Dictionary<string, string>());
    }
}

/// <summary>An engine whose sample a test may replace while the rest stays the real one.</summary>
internal sealed class SwitchableEngine(IStudioEngine inner, Func<Func<string, int, StudioBindings, CancellationToken, Task<string>>?> sample) : IStudioEngine
{
    public DebugCutter Cutter => inner.Cutter;

    public Task<string> SampleAsync(string yaml, int rows, StudioBindings bindings, CancellationToken ct) =>
        sample() is { } replaced ? replaced(yaml, rows, bindings, ct) : inner.SampleAsync(yaml, rows, bindings, ct);

    public Task<string> SampleForModelAsync(string yaml, int rows, StudioBindings bindings, CancellationToken ct) =>
        inner.SampleForModelAsync(yaml, rows, bindings, ct);

    public Task<string> DebugSampleAsync(string yaml, int rows, StudioBindings bindings, CancellationToken ct) =>
        inner.DebugSampleAsync(yaml, rows, bindings, ct);

    public Task<RunOutcome> RunAsync(string yaml, StudioBindings bindings, CancellationToken ct) => inner.RunAsync(yaml, bindings, ct);
}

internal static class StudioEngines
{
    /// <summary>The engine <c>dtpipe studio</c> builds, over the services of a test.</summary>
    public static StudioEngine Real(IServiceProvider services) => new(
        services.GetRequiredService<JobAnalysis>(), services.GetRequiredService<JobRunner>(),
        new DebugCutter(services.GetServices<IStreamReaderFactory>().ToList(), services.GetServices<IDataWriterFactory>().ToList(),
            services.GetServices<IStreamTransformerFactory>().ToList()));
}
