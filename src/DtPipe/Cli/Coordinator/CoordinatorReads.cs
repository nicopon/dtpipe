using System.Text.Json;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Cli.Coordinator;

/// <summary>
/// What a host adds to the coordinator's read tools: how it reaches the link the person connected, and what it answers for a
/// library job that holds a credential as a value. <c>dtpipe studio</c> reads its slot and asks the person on a card;
/// <c>dtpipe mcp</c> reads the link it was started with and has nobody to ask.
/// </summary>
internal interface ICoordinatorReadHost
{
    /// <summary>
    /// <paramref name="read"/> over the link, held for the whole exchange. A <see cref="CoordinatorRefusal"/> in the host's own words when no
    /// link is there or nobody is signed in to it, before anything reaches the coordinator, and when the coordinator does not answer.
    /// </summary>
    Task<T> ReadAsync<T>(Func<CoordinatorLink, CancellationToken, Task<T>> read, CancellationToken ct);

    /// <summary>
    /// Why the text of the library's <paramref name="id"/>, which <paramref name="yaml"/> is, does not reach the model, in words it
    /// relays; null to send it. Asked once the link is released, so nothing of it waits on the coordinator.
    /// </summary>
    Task<string?> WithheldAsync(string id, string yaml, CancellationToken ct);
}

/// <summary>
/// The coordinator's read tools, one implementation for every host that offers them: their descriptions, read by the model in each
/// host alike, and their answers, which read the coordinator and never write to it. None starts a run, publishes or deploys, and
/// none is given a token or a key: the host holds the link.
/// </summary>
internal static class CoordinatorReads
{
    /// <summary>
    /// Each tool by its name, answered from the arguments of its call: the one table every host dispatches through, so a tool the
    /// catalogue offers is answered by the host that offers it, never by another's. A plan's text is read from <c>yamlContent</c>
    /// alone.
    /// </summary>
    private static readonly Dictionary<string, Func<ICoordinatorReadHost, Func<string, string?>, CancellationToken, Task<string>>> Answers = new()
    {
        ["list-bricks"] = (host, _, ct) => BricksAsync(host, ct),
        ["preview-brick"] = (host, argument, ct) => PreviewBrickAsync(host, argument("brick"), ct),
        ["list-library"] = (host, _, ct) => LibraryAsync(host, ct),
        ["read-library-job"] = (host, argument, ct) => ReadLibraryJobAsync(host, argument("id"), ct),
        ["check-edges"] = (host, argument, ct) => EdgeProtectionsAsync(host, argument("yamlContent"), ct),
    };

    /// <summary>
    /// The tools' names, as the catalogue offers them: <c>AgentToolNameDriftTests</c> holds them against it, and the studio's role
    /// prompt must brief the model on each.
    /// </summary>
    internal static IReadOnlyCollection<string> Tools => Answers.Keys;

    /// <summary>
    /// The answer of the read tool <paramref name="toolName"/> names, as <paramref name="normalise"/> compares tool names, its
    /// arguments read through <paramref name="argument"/>; null when it names no read of the coordinator.
    /// </summary>
    public static Task<string>? Answer(
        ICoordinatorReadHost host, string toolName, Func<string, string> normalise, Func<string, string?> argument, CancellationToken ct)
    {
        var asked = normalise(toolName);
        return Answers.FirstOrDefault(a => normalise(a.Key) == asked).Value?.Invoke(host, argument, ct);
    }

    /// <summary>The refusal of an id that names no pipeline, as the coordinator's library spells its ids.</summary>
    public static string NotAPipelineId(string? id) => $"'{id}' is not a pipeline id: lowercase letters, digits and '-'.";

    public const string ListBricks =
        "List what the connected coordinator offers: its nodes and the bricks they expose, each with its kind, version, parameters and key. Needs the person to be signed in to a coordinator.";

    public const string PreviewBrick =
        "Read the first rows of a brick, and the types of its columns, from the node that exposes it, with the brick's default parameters. Needs the person to be signed in to a coordinator.";

    public const string BrickKey = "The brick's key, as list-bricks gives it.";

    public const string ListLibrary =
        "List the pipelines of the connected coordinator's library, each with the version of its job. Needs the person to be signed in to a coordinator.";

    public const string ReadLibraryJob =
        "Read the text of a job of the connected coordinator's library. Needs the person to be signed in to a coordinator.";

    public const string PipelineId = "The pipeline's id, as list-library gives it.";

    public const string CheckEdges =
        "Ask the connected coordinator what its nodes would do now with the edges of a job, in its words: starts nothing, writes nothing, publishes nothing. Needs the person to be signed in to a coordinator.";

    public const string CandidateJob = "The job's YAML.";

    /// <summary>The coordinator's catalog of bricks and nodes, read again, as the page reads it.</summary>
    public static async Task<string> BricksAsync(ICoordinatorReadHost host, CancellationToken ct)
    {
        var catalog = await host.ReadAsync(async (link, token) => await link.RefreshCatalogAsync(token), ct);
        return Json(new { nodes = catalog?.Nodes ?? [], bricks = catalog?.Bricks ?? [] });
    }

    /// <summary>
    /// A brick's first rows and their types, read by its node with the brick's defaults, as the page's card reads them. A key the
    /// catalog read last lacks reads the catalog again first, so a brick announced since is found.
    /// </summary>
    public static async Task<string> PreviewBrickAsync(ICoordinatorReadHost host, string? key, CancellationToken ct) =>
        Json(await host.ReadAsync(async (link, token) =>
        {
            if (string.IsNullOrWhiteSpace(key)) throw new CoordinatorRefusal(RefusalKind.Invalid, "preview-brick needs the brick's 'brick' key, as list-bricks gives it.");
            var brick = (await link.CatalogHoldingAsync([key], token))?.Bricks.FirstOrDefault(b => b.Key == key)
                ?? throw new CoordinatorRefusal(RefusalKind.NotFound, $"'{key}' is no brick the coordinator lists: list the bricks for their keys.");
            return await link.PreviewAsync(brick.Node, brick.Id, token);
        }, ct));

    /// <summary>The pipelines of the coordinator's library, each with the version of its job.</summary>
    public static async Task<string> LibraryAsync(ICoordinatorReadHost host, CancellationToken ct) =>
        Json(new { pipelines = await host.ReadAsync(async (link, token) => await link.LibraryAsync(token), ct) });

    /// <summary>
    /// A library pipeline's job for the model, unless the host withholds it: it holds a credential as a value. The link is held for
    /// the read alone.
    /// </summary>
    public static async Task<string> ReadLibraryJobAsync(ICoordinatorReadHost host, string? id, CancellationToken ct)
    {
        if (!CoordinatorApi.IsPipelineId(id)) throw new CoordinatorRefusal(RefusalKind.Invalid, NotAPipelineId(id));
        var job = await host.ReadAsync(async (link, token) => await link.LibraryJobAsync(id!, token), ct)
            ?? throw new CoordinatorRefusal(RefusalKind.NotFound, $"'{id}' is not in the library.");
        if (await host.WithheldAsync(job.Id, job.Yaml, ct) is { } withheld) return Json(new { withheld });
        return Json(new { id = job.Id, yaml = job.Yaml, commit = job.Commit });
    }

    /// <summary>
    /// What the coordinator's nodes would do with the edges of a candidate job, in the coordinator's words, as the page's check reads
    /// it: a read that starts nothing and keeps nothing. A credential written as a value is not sent, and the answer says so.
    /// </summary>
    public static async Task<string> EdgeProtectionsAsync(ICoordinatorReadHost host, string? yaml, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(yaml)) throw new CoordinatorRefusal(RefusalKind.Invalid, "check-edges needs the job's text as 'yamlContent'.");
        return Json(await host.ReadAsync(async (link, token) =>
            JobSecrets.LibraryRefusal(yaml) is { } secrets
                ? new EdgeProtectionsResponse(false, $"The job was not sent: {secrets}", [])
                : await link.EdgeProtectionsAsync(yaml, token), ct));
    }

    private static string Json(object value) => JsonSerializer.Serialize(value, JsonSerializerOptions.Web);
}
