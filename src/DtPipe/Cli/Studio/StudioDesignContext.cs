using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Expressions;
using DtPipe.Cli.Node;
using DtPipe.Cli.Security;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Cli.Studio;

/// <summary>
/// Shared workspace-bound design, brick recognition, secret checking, and sampling helpers used across job, debug,
/// run, coordinator, and agent routes. Reads the workspace and coordinator slots live on each call.
/// </summary>
internal sealed class StudioDesignContext(
    WorkspaceSlot workspace,
    CoordinatorSlot coordinator,
    EngineSlot engineSlot,
    StudioTools tools)
{
    private StudioWorkspace CurrentWorkspace => workspace.Current;

    private CoordinatorLink? Coordinator => coordinator.Current;

    /// <summary>A job's path, confined to the folder, or null for none.</summary>
    public string? JobPath(string? relative)
    {
        if (string.IsNullOrEmpty(relative)) return null;
        CurrentWorkspace.Folder.ResolveForWrite(relative);
        return relative;
    }

    /// <summary>The designer's model over the catalog read last: what a card names is found, nothing is recognised.</summary>
    public DesignService Design() =>
        tools.DesignWith is { } with && Coordinator is { } link ? with(new StudioBricks(link.Catalog)) : tools.Design;

    /// <summary>
    /// The model for taking <paramref name="yaml"/> apart: the coordinator says what each branch is when a
    /// person is signed in; otherwise no branch is a brick and each opens as a local card.
    /// </summary>
    public async Task<DesignService> DesignForAsync(string yaml, CancellationToken ct)
    {
        // Held where the link is awaited, whichever route asks: opening a job and the agent's save ask it too.
        using var hold = coordinator.Hold();
        if (tools.DesignWith is not { } with || hold.Value is not { } link) return tools.Design;
        string job;
        try { job = ForRecognition(yaml); }
        catch (Exception) { return Design(); }
        // Nothing to ask for a job none of whose branches references a brick: it never leaves this machine.
        var answers = job.Length == 0 ? null : await link.RecognizeAsync(job, ct);
        return with(new StudioBricks(link.Catalog, job, answers));
    }

    /// <summary>
    /// What the coordinator is asked to recognise: only the top-level branches that are a reference to a brick
    /// (<see cref="BrickRef.Of"/>), so a branch of this machine, a connection string included, is never sent. A
    /// reference it misses opens as a local card, which loses nothing. Empty when no branch qualifies.
    /// </summary>
    public static string ForRecognition(string yaml)
    {
        var kept = new YamlMappingNode();
        foreach (var (alias, branch) in JobYaml.Branches(JobYaml.Parse(yaml)))
            if (BrickRef.Of(alias, branch) is not null) kept.Add(alias, JobYaml.CloneBranch(branch));
        return kept.Children.Count == 0 ? "" : JobYaml.Serialize(kept);
    }

    /// <summary>
    /// The job a sample or a run gives the engine here, each brick card bound, or the refusal that says why it cannot run here:
    /// a source brick while nobody is signed in, a branch that uses the brick scheme as no reference does, a reference no card
    /// binds. The engine has no <c>brick:</c>, and what is left of it fails there before the branch can give a reason. The
    /// composition the page shows asks it too (<see cref="WithRunHere"/>), so Problems says it before a run does.
    /// </summary>
    public BrickSampling RunnableHere(string yaml, List<SampledBrick>? bricks, string gesture) =>
        BrickSampling.RunnableHere(yaml, bricks, gesture, Coordinator);

    /// <summary>
    /// The composition of the page's cards, with the refusal a sample or a run here would give among its warnings: the job
    /// composes, and runs only on a node or once signed in. A composition with errors says those first.
    /// </summary>
    public DesignResult WithRunHere(DesignResult composed)
    {
        if (!composed.Valid) return composed;
        var bricks = composed.Model.Steps.Where(s => s.Brick is not null && s.Alias is not null)
            .Select(s => new SampledBrick(composed.Steps.FirstOrDefault(i => i.Alias == s.Alias)?.Branch ?? s.Alias!, s.Brick!))
            .ToList();
        try
        {
            RunnableHere(composed.Yaml, bricks, "run");
            return composed;
        }
        catch (CoordinatorRefusal refusal) { return composed with { Warnings = [.. composed.Warnings, refusal.Message] }; }
        catch (Exception ex) when (ex is FormatException or YamlDotNet.Core.YamlException) { return composed; }
    }

    /// <summary>The catalog read from the coordinator while a person is signed in to it, or null.</summary>
    public BrickCatalogView? SignedInCatalog() => BrickSampling.SignedInCatalog(Coordinator);

    /// <summary>
    /// The parameters the catalog read last says <paramref name="bricks"/> declare on their nodes (<see cref="BrickSampling.DeclaredBy"/>):
    /// none without a catalog, for a brick it does not hold or whose node is offline.
    /// </summary>
    public IReadOnlyList<BrickParameters> DeclaredBy(List<SampledBrick>? bricks) => BrickSampling.DeclaredBy(bricks, Coordinator?.Catalog);

    /// <summary>The job with each brick's branch replaced as a sample replaces it; as it is when that cannot be done.</summary>
    public string WithoutBricks(string yaml, List<SampledBrick>? bricks)
    {
        try { return BrickSampling.Of(yaml, bricks, Coordinator?.Catalog).Yaml; }
        catch (Exception ex) when (ex is CoordinatorRefusal or FormatException or YamlDotNet.Core.YamlException) { return yaml; }
    }

    /// <summary>
    /// The sample of <paramref name="yaml"/> through the studio's one sample path, with its bricks bound as a
    /// sample binds them, its variables armed for this call alone and the engine slot held. <paramref name="rewrite"/>
    /// gives the job to run from the one the bricks left: the debug run's cut. With <paramref name="slotHeld"/> the caller holds the
    /// engine slot already (the agent waits for it) and the sample takes none: one holder, never two, so the agent never meets the
    /// 409 a page's sample gets from a slot that is taken.
    /// </summary>
    public async Task<string> SampleCoreAsync(string yaml, int rows, string? path, List<SampledBrick>? bricks,
        Func<string, int, StudioBindings, CancellationToken, Task<string>> sampler,
        Func<string, IReadOnlyDictionary<string, string>, (string Yaml, IReadOnlySet<string> Dropped, IReadOnlySet<string> Unread)>? rewrite, CancellationToken ct,
        bool slotHeld = false)
    {
        // Each brick's branch is read or written on its node: here, its rows come from the coordinator.
        var sampling = RunnableHere(yaml, bricks, "sample");

        // Every variable resolves before anything runs, and is named when it would not.
        var ws = CurrentWorkspace;
        var launch = ws.Variables.LaunchEnvironment(JobPath(path), sampling.Yaml);
        var parameters = ws.Variables.LaunchParameters(JobPath(path), sampling.Yaml, sampling.Declared);

        using var lease = slotHeld ? null : engineSlot.Take("A sample");
        return await sampling.RunBoundAsync(Coordinator, rows,
            brick => ws.Variables.BrickValues(JobPath(path), sampling.Declared?.FirstOrDefault(d => d.Key == brick.Key)),
            ws.Local.SampleFile, rewrite,
            async (yamlToRun, bound) =>
            {
                // The run reads ${{NAME}} through its own resolver, which asks the launch values first: each chosen
                // value is this action's alone, and the process environment is never written.
                using var armed = LaunchValues.Arm(launch);
                // A parameter's value is judged by its type when the job is read, never handed to the resolver above.
                using var parametersArmed = ParameterOverride.Arm(parameters);
                // Nobody watches the terminal for a prompt: a run that would ask one fails instead.
                using var _ = NonInteractiveGuard.Suppress();
                return await sampler(yamlToRun, rows, new StudioBindings(bound.Input, bound.Output), ct);
            }, ct);
    }
}
