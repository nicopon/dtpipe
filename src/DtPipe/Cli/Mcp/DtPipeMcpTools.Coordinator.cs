using System;
using System.ComponentModel;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Cli.Coordinator;
using DtPipe.Jobs;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Server;

namespace DtPipe.Cli.Mcp;

/// <summary>
/// The coordinator's read tools, and the distributed jobs <c>validate-yaml-job</c> and <c>dry-run</c> take, over the link
/// <c>dtpipe mcp</c> was started with (<see cref="McpCoordinator"/>). The tools are offered whether or not a link is there, so the
/// set a client lists never depends on the command line; without one each refuses in words that tell the model the person
/// restarts the server. None writes to the coordinator, publishes, deploys or starts a run. The studio answers the same tools
/// through its own hosts (<see cref="ICoordinatorReadHost"/>, <see cref="IBrickJobHost"/>): one implementation,
/// <see cref="CoordinatorReads"/> and the two functions below.
/// </summary>
public partial class DtPipeMcpTools
{
    /// <summary>The coordinator of <c>dtpipe mcp</c>; null where the host registered none, which reads as no link.</summary>
    private McpCoordinator? Coordinator => _serviceProvider.GetService<McpCoordinator>();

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
        try { return await read(Coordinator ?? throw new CoordinatorRefusal(RefusalKind.Conflict, McpCoordinator.NoCoordinator)); }
        catch (CoordinatorRefusal refusal) { return JsonSerializer.Serialize(new { error = refusal.Message }); }
    }

    /// <summary>
    /// <c>validate-yaml-job</c> of a job in which a branch references a brick: the engine has no <c>brick:</c>, so the job is judged
    /// by <paramref name="validate"/> as <paramref name="host"/> binds it. The binding's refusal (nobody signed in, a brick no node
    /// offers, a reference used as none) is the tool's own failure. Without a host, refused with the bricks named and what the
    /// person does. A job whose other branches reach what a runner cannot is refused first, signed in or not
    /// (<see cref="RunnerReachRefusal"/>). Every host answers through it.
    /// </summary>
    internal static async Task<string> ValidateBoundAsync(IBrickJobHost? host, string yaml, Func<string, Task<string>> validate, CancellationToken ct)
    {
        if (RunnerReachRefusal(yaml) is { } reach) return JsonSerializer.Serialize(new { success = false, errors = new[] { reach } });
        string bound;
        try { bound = await (host ?? throw new CoordinatorRefusal(RefusalKind.Conflict, McpCoordinator.RefusalOf(yaml))).BindAsync(yaml, ct); }
        catch (CoordinatorRefusal refusal) { return JsonSerializer.Serialize(new { success = false, errors = new[] { refusal.Message } }); }
        return await validate(bound);
    }

    /// <summary>
    /// <c>dry-run</c> of a job in which a branch references a brick, sampled as <paramref name="host"/> binds it, over at least one
    /// row, and worded as this tool words every other. Without a host, when the host cannot bind it, or when its other branches
    /// reach what a runner cannot, refused as <see cref="ValidateBoundAsync"/> refuses, at the validation stage. Every host answers
    /// through it.
    /// </summary>
    internal static async Task<string> SampleBoundAsync(IBrickJobHost? host, string yaml, int rows, CancellationToken ct)
    {
        if (RunnerReachRefusal(yaml) is { } reach)
            return JsonSerializer.Serialize(new { success = false, stage = "validation", errors = new[] { reach } });
        try { return await (host ?? throw new CoordinatorRefusal(RefusalKind.Conflict, McpCoordinator.RefusalOf(yaml))).SampleForModelAsync(yaml, Math.Max(rows, 1), ct); }
        catch (CoordinatorRefusal refusal) { return JsonSerializer.Serialize(new { success = false, stage = "validation", errors = new[] { refusal.Message } }); }
    }

    /// <summary>
    /// The refusal of a job that uses a brick and whose other branches reach what a runner cannot (<see cref="RunnerReach"/>), or
    /// null: such a job can be neither published nor run here with its bricks, so a check that passed it would vouch for a job that
    /// works nowhere. The page's composition says the same as a warning, and its own preview still samples the job. A text that is
    /// not YAML is the binding's to report.
    /// </summary>
    internal static string? RunnerReachRefusal(string yaml)
    {
        try { return RunnerReach.OfJob(JobYaml.Parse(yaml)) is { Count: > 0 } reaches ? RunnerReach.Sentence(reaches) : null; }
        catch (Exception ex) when (ex is FormatException or YamlDotNet.Core.YamlException) { return null; }
    }
}
