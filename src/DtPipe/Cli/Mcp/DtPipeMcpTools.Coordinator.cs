using System;
using System.ComponentModel;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Cli.Studio;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Server;

namespace DtPipe.Cli.Mcp;

/// <summary>
/// The coordinator's read tools, and the distributed jobs <c>validate-yaml-job</c> and <c>dry-run</c> take, over the link
/// <c>dtpipe mcp</c> was started with (<see cref="McpCoordinator"/>). The tools are offered whether or not a link is there, so the
/// set a client lists never depends on the command line; without one each refuses in words that tell the model the person
/// restarts the server. None writes to the coordinator, publishes, deploys or starts a run. The studio answers the same tools
/// through its own link (<see cref="StudioAgentTools"/>): one implementation, <see cref="CoordinatorReads"/>.
/// </summary>
public partial class DtPipeMcpTools
{
    /// <summary>
    /// The coordinator of <c>dtpipe mcp</c> once it serves (<see cref="McpCoordinator.Serve"/>); null in a host that binds a job's
    /// bricks itself before it calls a tool.
    /// </summary>
    private McpCoordinator? Serving => _serviceProvider.GetService<McpCoordinator>() is { Serving: true } coordinator ? coordinator : null;

    /// <summary>Whether <paramref name="yaml"/> is a distributed job this server binds itself before the engine sees it.</summary>
    private bool BindsBricks(string yaml) => Serving is not null && BrickSampling.UsesBricks(yaml);

    private static readonly McpCoordinator NoLink = new();

    [McpServerTool(Name = "list-bricks")]
    [Description(CoordinatorReads.ListBricks)]
    public Task<string> ListBricks(CancellationToken ct = default) =>
        ReadCoordinatorAsync(host => CoordinatorReads.BricksAsync(host, ct));

    [McpServerTool(Name = "preview-brick")]
    [Description(CoordinatorReads.PreviewBrick)]
    public Task<string> PreviewBrick([Description(CoordinatorReads.BrickKey)] string brick, CancellationToken ct = default) =>
        ReadCoordinatorAsync(host => CoordinatorReads.PreviewBrickAsync(host, brick, ct));

    [McpServerTool(Name = "list-library")]
    [Description(CoordinatorReads.ListLibrary)]
    public Task<string> ListLibrary(CancellationToken ct = default) =>
        ReadCoordinatorAsync(host => CoordinatorReads.LibraryAsync(host, ct));

    [McpServerTool(Name = "read-library-job")]
    [Description(CoordinatorReads.ReadLibraryJob)]
    public Task<string> ReadLibraryJob([Description(CoordinatorReads.PipelineId)] string id, CancellationToken ct = default) =>
        ReadCoordinatorAsync(host => CoordinatorReads.ReadLibraryJobAsync(host, id, ct));

    [McpServerTool(Name = "check-edges")]
    [Description(CoordinatorReads.CheckEdges)]
    public Task<string> CheckEdges([Description(CoordinatorReads.CandidateJob)] string yamlContent, CancellationToken ct = default) =>
        ReadCoordinatorAsync(host => CoordinatorReads.EdgeProtectionsAsync(host, yamlContent, ct));

    /// <summary>A read's answer, or its refusal as the studio's agent is given one: <c>{"error": …}</c>, never a protocol error.</summary>
    private async Task<string> ReadCoordinatorAsync(Func<ICoordinatorReadHost, Task<string>> read)
    {
        try { return await read(Serving ?? NoLink); }
        catch (Exception ex) when (ex is not OperationCanceledException) { return JsonSerializer.Serialize(new { error = ex.Message }); }
    }

    /// <summary>
    /// <c>validate-yaml-job</c> of a job in which a branch references a brick: the engine has no <c>brick:</c>, so the job is judged
    /// as it reads once bound, through the path the studio's agent takes (<see cref="StudioDesignContext.RunnableHere(string, System.Collections.Generic.IReadOnlyList{SampledBrick}?, string, CoordinatorLink?)"/>).
    /// Without a coordinator signed in, refused with the bricks named and what the person does.
    /// </summary>
    private string ValidateBrickJob(string yaml)
    {
        try
        {
            var link = Serving?.SignedIn ?? throw new StudioRefusal(409, McpCoordinator.RefusalOf(yaml));
            return ValidateYamlJob(StudioDesignContext.RunnableHere(yaml, BrickSampling.BricksOf(yaml), "validate", link).Yaml);
        }
        catch (StudioRefusal refusal)
        {
            return JsonSerializer.Serialize(new { success = false, errors = new[] { refusal.Message } });
        }
    }

    /// <summary>
    /// <c>dry-run</c> of a job in which a branch references a brick, bound as a sample binds it (<see cref="BrickSampling.RunBoundAsync"/>):
    /// a source brick's rows read from its node through the coordinator, a sink brick's written to a throwaway file, and the sample
    /// worded as this tool words every other. Without a coordinator signed in, refused as <see cref="ValidateBrickJob"/> refuses.
    /// </summary>
    private async Task<string> SampleBrickJobAsync(string yaml, int rows, CancellationToken ct)
    {
        try
        {
            var coordinator = Serving!;
            var link = coordinator.SignedIn ?? throw new StudioRefusal(409, McpCoordinator.RefusalOf(yaml));
            var sampling = StudioDesignContext.RunnableHere(yaml, BrickSampling.BricksOf(yaml), "sample", link);
            rows = Math.Max(rows, 1);
            return await sampling.RunBoundAsync(link, rows, _ => null, coordinator.SampleFile, rewrite: null,
                (bound, bindings) => SampleForModel(_analysis, bound, rows, bindings.Input, bindings.Output, ct), ct);
        }
        catch (StudioRefusal refusal)
        {
            return JsonSerializer.Serialize(new { success = false, stage = "validation", errors = new[] { refusal.Message } });
        }
    }
}
