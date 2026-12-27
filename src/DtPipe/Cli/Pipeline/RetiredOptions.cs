using YamlDotNet.RepresentationModel;

namespace DtPipe.Cli.Pipeline;

/// <summary>
/// The options dtpipe no longer declares, each with what replaces it: refused by name on the command line
/// (<see cref="PipelineLexer"/>) and in a job file (<see cref="Configuration.JobFileParser"/>). An undeclared switch or key is
/// otherwise a warning at most, so a run that still carries one would exit 0 and do less than it says.
/// </summary>
internal static class RetiredOptions
{
    private const string SchemaSave = "schema-save";

    private static readonly Dictionary<string, string> Replacements = new(StringComparer.OrdinalIgnoreCase)
    {
        ["retry"] = "dtpipe does not run a failed export again. The scheduler that started it runs it again, "
                  + "and a write strategy of Upsert or a cursor makes that run resume rather than repeat "
                  + "(docs/guides/production.md).",
        [SchemaSave] = "a contract is the one schema file dtpipe writes, and '--contract-save' ('contract-save' in a job file) writes it "
                     + "from what a branch produces, its steps included. For the schema of a source, run it with no step: "
                     + Contracts.DeclaredSchema.CaptureCommand("<file>") + ". '--schema-load <file>' reads it.",
    };

    /// <summary>Why the switch <paramref name="flag"/> is refused, or null when it is none of them.</summary>
    public static string? FlagRefusal(string flag)
        => flag.StartsWith("--", StringComparison.Ordinal) && Replacements.TryGetValue(flag[2..], out var replacement)
            ? $"Flag '{flag}' does not exist any more: {replacement}"
            : null;

    /// <summary>Why the branch <paramref name="alias"/> of a job file is refused, or null when it holds none of them.</summary>
    public static string? KeyRefusal(string alias, YamlMappingNode branch)
    {
        var blocks = DtPipe.Jobs.JobYaml.Mapping(branch, DtPipe.Jobs.JobKeys.ProviderOptions)?.Children.Values.OfType<YamlMappingNode>() ?? [];
        return blocks.Prepend(branch)
            .SelectMany(block => block.Children.Keys.OfType<YamlScalarNode>())
            .Any(key => OptionBinder.SameKey(key.Value ?? "", SchemaSave))
                ? $"'{alias}' sets '{SchemaSave}', which does not exist any more: {Replacements[SchemaSave]}"
                : null;
    }
}
