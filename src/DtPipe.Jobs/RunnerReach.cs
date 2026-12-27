using YamlDotNet.RepresentationModel;

namespace DtPipe.Jobs;

/// <summary>What a branch reaches on the host beside its edges, by the key that reaches it; never the value, which may be a connection string.</summary>
public sealed record BranchReach(string Alias, string Key);

/// <summary>
/// What a branch on a runner may reach: its edges and nothing else. A runner hosts no data and the fragments of every run share
/// its host, so a file, a database or a script a branch reached there would carry rows between two flows the coordinator never
/// judged together. In a job that references a brick, every branch that is no brick runs on a runner, so the one list of what a
/// branch reaches judges a job before it leaves this machine (<see cref="OfJob"/>: the designer's composition, the agent's checks)
/// and a runner's fragment once it is planned (<c>RunnerEndpoints</c>, which reads <see cref="Places"/> and
/// <see cref="RunsInitScript"/>).
/// </summary>
public static class RunnerReach
{
    /// <summary>The key a branch's DuckDB init script is reported under.</summary>
    public const string InitScript = "duck-init";

    /// <summary>What a branch keeps on the host's disk beside its reader and writer, as the job file names it.</summary>
    public static readonly IReadOnlyList<string> Places =
        ["checkpoint", "from-checkpoint", "contract-save", "from-contract", "schema-load", "metrics-path", "cursor", "state"];

    /// <summary>Whether <paramref name="branch"/> runs a DuckDB init script, which reaches what its edges do not.</summary>
    public static bool RunsInitScript(YamlMappingNode branch) =>
        JobYaml.Mapping(branch, JobKeys.ProviderOptions) is { } options
        && JobYaml.Mapping(options, "sql") is { } sql && JobYaml.Has(sql, InitScript);

    /// <summary>
    /// When one of <paramref name="branches"/> references a brick, each other branch's reach beyond the branches it is wired to: an
    /// input or an output of its own, a place on the host's disk, an init script. None when no branch references a brick: such a
    /// job runs where it is. A branch that uses the brick scheme as no reference does is left to <see cref="BrickRef.Misuse"/>.
    /// </summary>
    public static IReadOnlyList<BranchReach> OfJob(IEnumerable<(string Alias, YamlMappingNode Branch)> branches)
    {
        var all = branches.ToList();
        if (!all.Any(b => BrickRef.Of(b.Alias, b.Branch) is not null)) return [];
        var found = new List<BranchReach>();
        foreach (var (alias, branch) in all)
        {
            if (BrickRef.Of(alias, branch) is not null || BrickRef.Misuse(alias, branch) is not null) continue;
            if (JobYaml.Has(branch, JobKeys.Input)) found.Add(new(alias, JobKeys.Input));
            if (JobYaml.Has(branch, JobKeys.Output)) found.Add(new(alias, JobKeys.Output));
            found.AddRange(Places.Where(k => JobYaml.Has(branch, k)).Select(k => new BranchReach(alias, k)));
            if (RunsInitScript(branch)) found.Add(new(alias, InitScript));
        }
        return found;
    }

    /// <summary><see cref="OfJob"/> over the top-level branches of <paramref name="job"/>.</summary>
    public static IReadOnlyList<BranchReach> OfJob(YamlMappingNode job) =>
        OfJob(JobYaml.Branches(job).Select(b => (b.Alias, b.Branch)));

    /// <summary>
    /// The one sentence a person and a model read for <paramref name="reaches"/>: why such a branch cannot be part of the job, what
    /// each branch reaches, and the two ways out. It names no tool, since every host shows it.
    /// </summary>
    public static string Sentence(IReadOnlyList<BranchReach> reaches) =>
        "This job uses a brick, so each branch that is not a brick runs on a runner of the coordinator, which holds no data and "
        + "reaches nothing but the branches wired to it: "
        + string.Join("; ", reaches.GroupBy(r => r.Alias, StringComparer.Ordinal)
            .Select(g => $"'{g.Key}' {string.Join(" and ", g.Select(r => What(r.Key)))}"))
        + ". Read and write a node's data through its bricks (a target no node offers yet is declared as a sink brick on a node "
        + "that holds it, by whoever runs that node), or leave the bricks out to run the job on this machine.";

    /// <summary>The words for one branch's reach, as a card shows them.</summary>
    public static string What(string key) => key switch
    {
        JobKeys.Input => "reads its own input",
        JobKeys.Output => "writes its own output",
        InitScript => "runs a duck-init script",
        _ => $"sets {key}",
    };
}
