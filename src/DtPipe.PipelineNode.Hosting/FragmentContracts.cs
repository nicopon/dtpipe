using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging;
using YamlDotNet.RepresentationModel;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// How a fragment's child holds a source brick to the contract its launch hands the node: a file of the run's own directory, named by the
/// branch the node composed as the schema it declares. The brick's text and its version do not move, and the contract is data the child
/// compares with, never a text it runs. What the child refuses comes back by a file too (<see cref="Read"/>).
/// </summary>
internal static class FragmentContracts
{
    // A refusal travels in one message of the node channel, whose size is bounded: a longer list closes the connection it is reported on.
    private const int MaxDifferences = 100;
    private const int MaxDetailLength = 500;

    /// <summary>
    /// Why <paramref name="contracts"/> cannot be applied to the job <paramref name="yaml"/>, or <c>null</c>: one names a rule this node does
    /// not know, or one is all that guards a source nothing was observed of (<see cref="ContractLaunch.Unobserved"/>) and <see cref="Arm"/>
    /// would leave it aside, on a brick that declares no schema of its own.
    /// </summary>
    public static string? Refusal(
        string yaml, IReadOnlyList<FragmentUnit> units, IReadOnlyDictionary<string, ContractLaunch> contracts, IReadOnlyDictionary<string, string>? parameters)
    {
        foreach (var (alias, contract) in contracts)
            if (ContractRules.Known(contract.Rule) is null)
                return $"'{alias}' is held to a contract under the rule '{contract.Rule}', which this node does not know.";
        foreach (var (alias, branch, contract) in Sources(JobYaml.Parse(yaml), units, contracts))
            if (contract.Unobserved && !BrickRules.DeclaresItsSchema(branch) && LeftAside(alias, branch, parameters) is { } reason)
                return $"the source of '{alias}' could not be read in time, and nothing would hold it to the contract its binding was checked with: {reason}. "
                    + "Declare the schema it reads in the brick (schema-load) to run it unread.";
        return null;
    }

    private static IEnumerable<(string Alias, YamlMappingNode Branch, ContractLaunch Contract)> Sources(
        YamlMappingNode job, IReadOnlyList<FragmentUnit> units, IReadOnlyDictionary<string, ContractLaunch> contracts)
    {
        var sources = units.Where(u => u.Kind is FragmentUnitKind.Source or FragmentUnitKind.SourceSend).Select(u => u.Key).ToHashSet(StringComparer.Ordinal);
        foreach (var (alias, branch) in JobYaml.Branches(job))
            if (sources.Contains(alias) && contracts.TryGetValue(alias, out var contract)) yield return (alias, branch, contract);
    }

    /// <summary>Why a contract does not describe what the branch <paramref name="alias"/> reads in this run, or <c>null</c> when it does.</summary>
    private static string? LeftAside(string alias, YamlMappingNode branch, IReadOnlyDictionary<string, string>? parameters)
    {
        if (BrickRules.SaysItsSchema(branch)) return "its text gives the types of what it reads";
        if (BrickRules.HasSteps(branch)) return "it carries steps, and that contract was taken after them";
        return ParameterValues.Read(alias, branch).Declarations.FirstOrDefault(d => parameters?.GetValueOrDefault(d.Name) is { } given && given != d.Default) is { } moved
            ? $"the run gives its parameter '{moved.Name}' another value than the default that contract was taken with"
            : null;
    }

    /// <summary>
    /// <paramref name="yaml"/> with the contract of each source brick declared on its branch, and the rule of each branch held to one. A contract is left
    /// aside where it does not describe what the branch reads: the owner said the schema or the types (<see cref="BrickRules.SaysItsSchema"/>),
    /// the brick carries steps, after which the contract was taken, or the run gives one of its parameters another value than the default an
    /// observation reads with.
    /// </summary>
    public static (string Yaml, IReadOnlyDictionary<string, string> Held) Arm(
        string yaml, IReadOnlyList<FragmentUnit> units, IReadOnlyDictionary<string, ContractLaunch> contracts,
        IReadOnlyDictionary<string, string>? parameters, string directory)
    {
        var job = JobYaml.Parse(yaml);
        var held = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (alias, branch, contract) in Sources(job, units, contracts))
        {
            if (LeftAside(alias, branch, parameters) is not null) continue;

            Directory.CreateDirectory(directory);
            var path = Path.GetFullPath(Path.Combine(directory, $"{alias}.contract.json"));
            File.WriteAllText(path, contract.Contract);
            JobYaml.Set(branch, "schema-load", path);
            JobYaml.Set(branch, "schema-load-mode", contract.Rule);
            held[alias] = contract.Rule;
        }
        return held.Count == 0 ? (yaml, held) : (JobYaml.Serialize(job), held);
    }

    /// <summary>The file of <paramref name="directory"/> a child writes its refusal of a source in.</summary>
    public static string RefusalPath(string directory) => Path.GetFullPath(Path.Combine(directory, "schema-refusal.json"));

    /// <summary>
    /// Why the child refused a source, or <c>null</c> when it wrote nothing, which is any other end; and nothing, with a warning, for a file
    /// that cannot be read. A list too long for the message ends with how many columns it leaves out. <paramref name="held"/> is what
    /// <see cref="Arm"/> held, by branch: a branch that is not in it was refused by the schema its own text declares.
    /// </summary>
    public static SchemaRefusal? Read(string path, IReadOnlyDictionary<string, string> held, ILogger logger)
    {
        try
        {
            if (!File.Exists(path)) return null;
            using var document = JsonDocument.Parse(File.ReadAllText(path));
            var differences = document.RootElement.GetProperty("differences").EnumerateArray()
                .Select(d => new SchemaDifference(d.GetProperty("column").GetString() ?? "", Cut(d.GetProperty("detail").GetString() ?? ""))).ToList();
            if (differences.Count > MaxDifferences)
                differences = [.. differences.Take(MaxDifferences), new SchemaDifference("…", $"{differences.Count - MaxDifferences} more")];
            var branch = document.RootElement.GetProperty("branch").GetString() ?? "";
            return new SchemaRefusal(branch, differences, held.GetValueOrDefault(branch));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or JsonException or KeyNotFoundException or InvalidOperationException)
        {
            logger.LogWarning("The refusal of a source could not be read: {Error}", ex.Message);
            return null;
        }
    }

    private static string Cut(string text) => text.Length <= MaxDetailLength ? text : string.Concat(text.AsSpan(0, MaxDetailLength), "…");
}
