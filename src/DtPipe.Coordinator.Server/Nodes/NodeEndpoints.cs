using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Coordinator.Server.Nodes;

/// <summary>
/// The nodes and the bricks they declare: what the pages and <c>dtpipe studio</c> read, the two reads of its rows a brick's own node
/// answers, and the read of its text that a node answers when its host enables it.
/// </summary>
internal static class NodeEndpoints
{
    /// <summary>The category of the log that names who read the rows of which brick.</summary>
    public const string ReadsLog = "DtPipe.Coordinator.Server.BrickReads";

    private const int PreviewRows = 20;

    public static void MapNodes(this RouteGroupBuilder api, RouteGroupBuilder designer)
    {
        api.MapGet("/nodes", (NodeInventory inventory) => inventory.Snapshot());
        api.MapGet("/nodes/topology", (NodeTopology topology, CancellationToken ct) => topology.ReadAsync(ct));
        api.MapGet("/bricks", (BrickCatalog bricks) => bricks.List());

        // What dtpipe studio reads of the bricks: the catalog, and what each branch of a job is. A job names a brick by
        // reference (BrickRef), so recognising a branch is reading its reference against the catalog; the studio only
        // reads the answer back.
        api.MapGet(CoordinatorApi.CatalogRoute, (NodeInventory inventory, BrickCatalog bricks) => new BrickCatalogView(
            [.. inventory.Snapshot().Select(n => new CatalogNode(n.Name, n.Online, n.Role == NodeRole.Runner ? "runner" : "data", n.DtpipeVersion, n.Groups))],
            bricks.Catalog()));
        // Where a brick is used, read when a person asks and never with the catalog: the pipelines of the library as they are now that
        // reference it, and the kept cursors built on it. It judges nothing and reads neither the catalog nor a brick's text, so a brick
        // that is referenced but no longer announced is listed like any other. It is no part of what dtpipe studio calls.
        api.MapGet("/bricks/{node}/{id}/usage", async (string node, string id, PipelineLibrary library, DeploymentManager deployments, ILibraryHeads heads, CancellationToken ct) =>
        {
            var key = $"{node}/{id}";
            var pipelines = new List<BrickUsePipeline>();
            foreach (var (pipeline, header, yaml) in await library.JobsAsync(ct))
            {
                var uses = BrickReferences.In(yaml).Values.Where(r => r.Key == key)
                    .Select(r => new BrickUseReference(r.Alias, r.IsSink ? "sink" : "source")).OrderBy(r => r.Alias, StringComparer.Ordinal).ToList();
                if (uses.Count > 0) pipelines.Add(new BrickUsePipeline(pipeline, header, deployments.ArmedOf(pipeline) is not null, uses));
            }
            var kept = deployments.Cursors.All().Where(c => c.Basis?.Any(b => b.Brick == key) == true).ToList();
            return new BrickUse(pipelines, await RunEndpoints.ListingsAsync(kept, deployments, heads, ct));
        });
        api.MapPost(CoordinatorApi.RecognizeRoute, (RecognizeRequest request, BrickCatalog bricks) =>
        {
            YamlDotNet.RepresentationModel.YamlMappingNode job;
            try { job = JobYaml.Parse(request.Job); }
            catch (Exception ex) { return Results.BadRequest(new { error = $"The job is not readable: {ShownFailure.Of(ex)}" }); }
            var answers = new Dictionary<string, Recognition>(StringComparer.Ordinal);
            foreach (var (alias, branch) in JobYaml.Branches(job))
            {
                var offered = BrickRef.Of(alias, branch) is { } reference && bricks.Find(reference.Key) is { } brick
                    && brick.Kind == (reference.IsSink ? BrickKind.Sink : BrickKind.Source) ? brick : null;
                answers[alias] = new Recognition(offered?.Key);
            }
            return Results.Ok(new RecognizeResponse(answers));
        });

        // The values a person chose for the brick's parameters ride along, judged by none of the coordinator's code: the node that owns the
        // brick judges them against its own declaration and reads nothing when one is refused. A check of a save never sends any. Without
        // values the read is the request every host answers, whatever its release (NodeRequests.ReadBrickAsync).
        // A brick is read by the node that owns it, never by the coordinator. Reading the rows of any brick is the designer's
        // right, whatever groups the flow matrix gives its node: rows reach the person through the control plane, never a
        // transfer, and each read is logged under the caller's name.
        designer.MapPost(CoordinatorApi.SampleRoute, async (string node, string id, int? rows, BrickReadRequest? read, NodeRequests nodes, HttpContext http, ILoggerFactory loggers, CancellationToken ct) =>
        {
            var bound = TimeSpan.FromSeconds(40);
            var limit = Math.Clamp(rows ?? CoordinatorApi.MaxSampleRows, 1, CoordinatorApi.MaxSampleRows);
            Logged(loggers, http, "a sample", node, id, limit);
            try
            {
                var sample = await nodes.ReadBrickAsync<BrickSample>(node, NodeChannel.SampleBrick, id, limit, read?.Parameters, bound, ct);
                return sample.Arrow is { } arrow ? Results.Bytes(arrow, "application/vnd.apache.arrow.stream") : Results.BadRequest(new { error = sample.Error });
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return Results.Json(new { error = $"{node} did not answer within {bound.TotalSeconds:F0}s." }, statusCode: StatusCodes.Status504GatewayTimeout);
            }
        });
        designer.MapPost(CoordinatorApi.PreviewRoute, async (string node, string id, BrickReadRequest? read, NodeRequests nodes, HttpContext http, ILoggerFactory loggers, CancellationToken ct) =>
        {
            var bound = TimeSpan.FromSeconds(40);
            Logged(loggers, http, "a preview", node, id, PreviewRows);
            try
            {
                var preview = await nodes.ReadBrickAsync<BrickPreview>(node, NodeChannel.PreviewBrick, id, PreviewRows, read?.Parameters, bound, ct);
                return preview.Error is null
                    ? Results.Ok(new BrickPreviewView(preview.Csv, preview.Columns?.Select(c => new CatalogColumn(c.Name, c.Type, c.IsNullable)).ToList()))
                    : Results.BadRequest(new { error = preview.Error });
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return Results.Json(new { error = $"{node} did not answer within {bound.TotalSeconds:F0}s." }, statusCode: StatusCodes.Status504GatewayTimeout);
            }
        });
        // A brick's text, read from its node when a designer asks and logged like a read of its rows: only a node whose host enables it
        // sends it (NodeRequests.ReadBrickTextAsync), and the answer goes back as it came, kept nowhere and in no event or log. It is no
        // part of what dtpipe studio calls, which never receives a brick's text.
        designer.MapGet("/bricks/{node}/{id}/text", async (string node, string id, NodeRequests nodes, HttpContext http, ILoggerFactory loggers, CancellationToken ct) =>
        {
            var bound = TimeSpan.FromSeconds(20);
            Logged(loggers, http, "the text", node, id);
            try
            {
                var text = await nodes.ReadBrickTextAsync(node, id, bound, ct);
                return text is { Error: null, Text: { } yaml } ? Results.Ok(new BrickTextView(yaml)) : Results.BadRequest(new { error = text.Error ?? $"{node} sent no text." });
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return Results.Json(new { error = $"{node} did not answer within {bound.TotalSeconds:F0}s." }, statusCode: StatusCodes.Status504GatewayTimeout);
            }
        });
    }

    /// <summary>A brick's text as its node sent it.</summary>
    private sealed record BrickTextView(string Text);

    /// <summary>One way a pipeline references a brick: the branch <see cref="Alias"/>, as a <c>source</c> or a <c>sink</c>.</summary>
    private sealed record BrickUseReference(string Alias, string Direction);

    /// <summary>A pipeline of the library that references the brick; <see cref="Armed"/> says whether it is armed, whatever the commit.</summary>
    private sealed record BrickUsePipeline(string Id, string? Header, bool Armed, IReadOnlyList<BrickUseReference> References);

    private sealed record BrickUse(IReadOnlyList<BrickUsePipeline> Pipelines, IReadOnlyList<RunEndpoints.CursorListing> Cursors);

    private static void Logged(ILoggerFactory loggers, HttpContext http, string read, string node, string brick, int rows) =>
        loggers.CreateLogger(ReadsLog).LogInformation("{Caller} asked {Node} for {Read} of brick {Brick}, up to {Rows} rows",
            TrustedIdp.CallerOf(http), node, read, brick, rows);

    private static void Logged(ILoggerFactory loggers, HttpContext http, string read, string node, string brick) =>
        loggers.CreateLogger(ReadsLog).LogInformation("{Caller} asked {Node} for {Read} of brick {Brick}", TrustedIdp.CallerOf(http), node, read, brick);
}
