using System.Globalization;
using System.Net.WebSockets;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Coordinator.Server.Runs;

/// <summary>The runs and the deployments: what is in flight, the queue, a run asked for or cancelled, and the stream the pages watch.</summary>
internal static partial class RunEndpoints
{
    [GeneratedRegex(@"^[A-Za-z][A-Za-z0-9_-]*\z")]
    private static partial Regex AliasPattern();

    private const int DefaultPage = 50;
    private const int MaxPage = 500;

    private static CursorView ViewOf(CursorRecord c) => new(c.Alias, c.Column, c.Type, c.Value, c.RunId, c.UpdatedAt, c.SetBy, ParametersOf(c), c.Key);

    /// <summary>
    /// The key a request names, <c>?name=value</c>: parameter names (<see cref="VariableTokens.IsName"/>), each once, with a value that is
    /// not empty. The refusal names what is wrong; an empty query is the empty key.
    /// </summary>
    private static (IReadOnlyDictionary<string, string> Key, string? Refusal) KeyOf(IQueryCollection query)
    {
        var key = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, values) in query)
        {
            if (!VariableTokens.IsName(name)) return (key, $"'{name}' is no parameter name: the key of a cursor is ?name=value, a parameter's name and its value.");
            if (values.Count != 1) return (key, $"'{name}' is given {values.Count} times: name each parameter of the key once.");
            if (string.IsNullOrEmpty(values[0])) return (key, $"'{name}' has no value: the key of a cursor gives each parameter a value.");
            key[name] = values[0]!;
        }
        return (key, null);
    }

    /// <summary>
    /// The values the entry's basis keeps, of its sink and its source together: a run gives a name one value, so the two never
    /// disagree. Those that key the entry (<c>per-value</c>) and those that never count (<c>shared</c>) are not among them, so two entries of
    /// one alias may show alike. Null for a cursor a person set, which has none yet, and for bricks that declare no such parameter.
    /// </summary>
    private static IReadOnlyDictionary<string, string>? ParametersOf(CursorRecord c) =>
        c.Basis?.SelectMany(b => b.Parameters ?? new Dictionary<string, string>()).DistinctBy(p => p.Key).ToDictionary(p => p.Key, p => p.Value) is { Count: > 0 } kept ? kept : null;

    /// <summary>
    /// A kept cursor with its pipeline, for the page that lists them all. <see cref="Orphan"/>: no library pipeline and no deployment
    /// holds the pipeline, so no run can read the cursor. A pipeline deleted from the library but still deployed is not one.
    /// </summary>
    internal sealed record CursorListing(
        string Pipeline, string Alias, string Column, string Type, string Value, string? RunId, DateTimeOffset UpdatedAt, string? SetBy, bool InLibrary, bool Orphan,
        IReadOnlyDictionary<string, string>? Parameters = null, IReadOnlyDictionary<string, string>? Key = null);

    /// <summary>
    /// <paramref name="kept"/> as the page that lists cursors reads them: with, per pipeline, whether the library holds it and whether it
    /// is an orphan. One reading for the list of every cursor and for the cursors a brick is the basis of.
    /// </summary>
    internal static async Task<List<CursorListing>> ListingsAsync(
        IReadOnlyList<CursorRecord> kept, DeploymentManager deployments, ILibraryHeads library, CancellationToken ct)
    {
        var inLibrary = new Dictionary<string, bool>(StringComparer.Ordinal);
        foreach (var pipeline in kept.Select(c => c.Pipeline).Distinct(StringComparer.Ordinal))
            inLibrary[pipeline] = CoordinatorApi.IsPipelineId(pipeline) && await library.HeadAsync(pipeline, ct) is not null;
        return kept.Select(c => new CursorListing(
            c.Pipeline, c.Alias, c.Column, c.Type, c.Value, c.RunId, c.UpdatedAt, c.SetBy,
            inLibrary[c.Pipeline], !inLibrary[c.Pipeline] && deployments.DeployedPlanId(c.Pipeline) is null, ParametersOf(c), c.Key)).ToList();
    }

    public static void MapRuns(this RouteGroupBuilder api, RouteGroupBuilder designer)
    {
        // The snapshot of a plan fixed by hand: the plan deployed last and its own run, whatever else is in flight.
        api.MapGet("/state", (DeploymentManager deployments, RunJournal journal) =>
        {
            var plan = deployments.ActivePlan;
            return new { plan, run = deployments.CurrentRun(plan?.PipelineId), history = journal.List(limit: 20) };
        });
        designer.MapPost("/runs", (RunRequest? request, DeploymentManager deployments, HttpContext http) =>
            deployments.Enqueue(request?.PipelineId, TrustedIdp.CallerOf(http), request?.Parameters));
        // The cursors of a pipeline: whoever sees the pipeline sees its values; the right to launch it resets or sets one.
        api.MapGet(CoordinatorApi.CursorsRoute, (string id, DeploymentManager deployments) =>
            CoordinatorApi.IsPipelineId(id)
                ? Results.Ok(deployments.Cursors.Of(id).Select(ViewOf).ToList())
                : Results.BadRequest(new { error = $"'{id}' is no pipeline id." }));
        // Every pipeline's cursors, with where each pipeline stands: the server says what is in the library and what is deployed, the page infers nothing.
        api.MapGet("/cursors", async (DeploymentManager deployments, ILibraryHeads library, CancellationToken ct) =>
            await ListingsAsync(deployments.Cursors.All(), deployments, library, ct));
        // The entry is named by the query string (CoordinatorApi.CursorRoute): a DELETE with none forgets every entry of the alias.
        designer.MapDelete(CoordinatorApi.CursorRoute, (string id, string alias, HttpRequest request, DeploymentManager deployments, HttpContext http) =>
        {
            if (!CoordinatorApi.IsPipelineId(id) || !AliasPattern().IsMatch(alias))
                return Results.BadRequest(new { error = "Name a pipeline and a branch." });
            var (key, refusal) = KeyOf(request.Query);
            if (refusal is not null) return Results.BadRequest(new { error = refusal });
            return deployments.ResetCursor(id, alias, key, TrustedIdp.CallerOf(http) ?? "")
                ? Results.NoContent()
                : Results.NotFound(new { error = key.Count == 0 ? $"'{id}' keeps no cursor for '{alias}'." : $"'{id}' keeps no cursor for '{alias}' with {ParameterSets.Show(key)}." });
        });
        designer.MapPut(CoordinatorApi.CursorRoute, async (string id, string alias, CursorSet? body, HttpRequest request, DeploymentManager deployments, HttpContext http, CancellationToken ct) =>
        {
            if (!CoordinatorApi.IsPipelineId(id) || !AliasPattern().IsMatch(alias) || string.IsNullOrEmpty(body?.Value))
                return Results.BadRequest(new { error = "Name a pipeline, a branch and a value: {\"value\": \"…\"}." });
            var (key, refusal) = KeyOf(request.Query);
            if (refusal is not null) return Results.BadRequest(new { error = refusal });
            return Results.Ok(ViewOf(await deployments.SetCursorAsync(id, alias, key, body.Type, body.Value, TrustedIdp.CallerOf(http) ?? "", ct)));
        });
        // The journal, newest first: a page of `limit` runs (50 when it is not given, at most MaxPage), of one pipeline and of one state
        // when they are named. X-Total-Count is how many runs answer those two filters before the page cuts them, from the page's snapshot.
        api.MapGet("/runs", (string? pipeline, string? state, int? limit, RunJournal journal, HttpContext http) =>
        {
            RunState? only = null;
            if (!string.IsNullOrEmpty(state))
            {
                // A table of the words, not Enum.TryParse, which takes "1" for a value.
                only = Enum.GetValues<RunState>().Cast<RunState?>().FirstOrDefault(s => string.Equals(s!.Value.Word(), state, StringComparison.OrdinalIgnoreCase));
                if (only is null)
                    return Results.BadRequest(new { error = $"'{state}' is no run state: {string.Join(", ", Enum.GetValues<RunState>().Select(s => s.Word()))}." });
            }
            var (runs, total) = journal.Page(pipeline, Math.Clamp(limit ?? DefaultPage, 1, MaxPage), only);
            http.Response.Headers["X-Total-Count"] = total.ToString(CultureInfo.InvariantCulture);
            return Results.Ok(runs);
        });
        // The latest run that is over of each pipeline, whole, however long ago it ended.
        api.MapGet("/runs/last", (RunJournal journal) => journal.Latest());
        api.MapGet("/runs/queue", (DeploymentManager deployments) => deployments.Queue);
        // One run, in flight, queued or journaled; the literal routes above take their own segment before this one.
        api.MapGet("/runs/{id}", (string id, DeploymentManager deployments) =>
            deployments.FindRun(id) is { } run ? Results.Ok(run) : Results.NotFound(new { error = $"'{id}' is no run the coordinator keeps." }));
        designer.MapPost("/runs/cancel", (CancelRequest? request, DeploymentManager deployments) =>
        {
            deployments.Cancel(request?.RunId);
            return Results.Accepted();
        });

        api.MapGet("/deployments", async (DeploymentManager deployments) => await deployments.DeploymentsAsync());
        designer.MapDelete("/deployments/{id}", async (string id, DeploymentManager deployments, CancellationToken ct) =>
        {
            await deployments.UndeployAsync(id, ct);
            return Results.Accepted();
        });

        // A WebSocket and not server-sent events: a proxy in front may hold a streamed response whole, and a WebSocket crosses it. The frames
        // are the stream's own, one JSON text message each.
        api.MapGet("/events", async (HttpContext context, EventBus bus, NodeInventory inventory, DeploymentManager deployments, IHostApplicationLifetime lifetime) =>
        {
            if (!context.WebSockets.IsWebSocketRequest)
                return Results.Problem("This route is a WebSocket: a client opens it with an upgrade request.", statusCode: StatusCodes.Status400BadRequest);
            // The cookie rides the upgrade, which no CORS rule judges: a page of another origin is refused here. A client that is no browser sends no Origin.
            if (!OriginIsOurs(context.Request))
                return Results.Problem("A page of another origin cannot open this stream.", statusCode: StatusCodes.Status403Forbidden);
            var json = context.RequestServices.GetRequiredService<Microsoft.Extensions.Options.IOptions<Microsoft.AspNetCore.Http.Json.JsonOptions>>().Value.SerializerOptions;
            var streamOptions = context.RequestServices.GetRequiredService<EventStreamOptions>();

            // An event of the bus carries its `seq` and the bus's `boot`, and `at`, when it happened, so a page opened later dates the
            // backlog it replays as it was, never as it loaded. A line sent from the backlog says `replay`; a live one carries no flag.
            // The backlog and the live events are split under the lock of `Subscribe`: an event is in one and never in both.
            EventFrame FrameOf(ServerEvent evt, bool replay) => new(evt.Type, evt.Data, evt.At, evt.Seq, bus.Boot, replay ? true : null);

            // The subscription precedes the upgrade because the page reads its state again when the socket opens: an upgrade made before it
            // would reopen the window in which an event reaches neither that read nor the stream.
            var (backlog, live, unsubscribe) = bus.Subscribe();
            try
            {
                // The socket's ping frames are the ones `UseWebSockets` sets, for every socket of the server.
                using var socket = await context.WebSockets.AcceptWebSocketAsync();
                using var ended = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted, lifetime.ApplicationStopping);
                // Nothing a page says is read, but only a read sees its close or its loss.
                var listening = Task.Run(async () =>
                {
                    var buffer = new byte[256];
                    try { while ((await socket.ReceiveAsync(buffer.AsMemory(), ended.Token)).MessageType != WebSocketMessageType.Close) { } }
                    catch (Exception ex) when (ex is OperationCanceledException or WebSocketException or IOException) { }
                    finally { ended.Cancel(); }
                });
                async Task WriteAsync(EventFrame frame) =>
                    await socket.SendAsync(JsonSerializer.SerializeToUtf8Bytes(frame, json), WebSocketMessageType.Text, true, ended.Token);
                try
                {
                    await WriteAsync(new("nodes", inventory.Snapshot(), null));
                    var plan = deployments.ActivePlan;
                    await WriteAsync(new("state", new { plan, run = deployments.CurrentRun(plan?.PipelineId) }, null));
                    await WriteAsync(new("deployments", await deployments.DeploymentsAsync(), null));
                    foreach (var evt in backlog.Where(e => e.Type == "log").TakeLast(150)) await WriteAsync(FrameOf(evt, replay: true));
                    while (!ended.Token.IsCancellationRequested)
                    {
                        while (live.TryRead(out var evt))
                            await WriteAsync(FrameOf(evt, replay: false));
                        using var beat = CancellationTokenSource.CreateLinkedTokenSource(ended.Token);
                        beat.CancelAfter(streamOptions.HeartbeatInterval);
                        try
                        {
                            if (!await live.WaitToReadAsync(beat.Token)) break;
                        }
                        catch (OperationCanceledException) when (!ended.Token.IsCancellationRequested)
                        {
                            // An application-level frame keeps L7 gateways and browser watchdogs aware that the stream is alive.
                            await WriteAsync(new("ping", new { }, null));
                        }
                    }
                }
                catch (Exception ex) when (ex is OperationCanceledException or WebSocketException or IOException) { }
                finally
                {
                    ended.Cancel();
                    await listening;
                }
                if (socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
                {
                    using var closeTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                    try { await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, closeTimeout.Token); }
                    catch (Exception ex) when (ex is OperationCanceledException or WebSocketException or IOException) { }
                }
            }
            finally { unsubscribe(); }
            return Results.Empty;
        });
    }
    private static bool OriginIsOurs(HttpRequest request) =>
        request.Headers.Origin.Count == 0
        || string.Equals(request.Headers.Origin.ToString(), $"{request.Scheme}://{request.Host}", StringComparison.OrdinalIgnoreCase);
}

/// <summary>One message of <c>/api/events</c>. The three snapshots written first come from no event of the bus: they carry no <c>seq</c> or <c>boot</c>.</summary>
internal sealed record EventFrame(
    string Type, object Data, DateTimeOffset? At,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] long? Seq = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Boot = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] bool? Replay = null);

internal sealed record EventStreamOptions(TimeSpan HeartbeatInterval)
{
    public static readonly EventStreamOptions Default = new(TimeSpan.FromSeconds(15));
}

internal sealed record RunRequest(string? PipelineId = null, IReadOnlyDictionary<string, string>? Parameters = null);
internal sealed record CancelRequest(string? RunId);
