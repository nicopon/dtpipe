using DtPipe.Core.Models;
using DtPipe.Core.Pipelines.Dag;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// Factory for creating <see cref="IStreamTransformer"/> instances from CLI arguments.
/// Registered alongside reader/writer/transformer factories so the CLI can detect
/// stream-transformer branches without a special "processor" concept.
/// </summary>
public interface IStreamTransformerFactory
{
    /// <summary>Human-readable name, e.g. "sql" or "merge".</summary>
    string ComponentName { get; }

    /// <summary>Display category shown in <c>dtpipe providers</c>, e.g. "Stream Processors".</summary>
    string Category { get; }

    /// <summary>
    /// When <c>true</c>, upstream branches that feed into this transformer must use
    /// Arrow memory channels (RecordBatch) rather than native object[] channels.
    /// </summary>
    bool RequiresArrowChannels { get; }

    /// <summary>
    /// Returns <c>true</c> if the given branch arguments indicate that this transformer
    /// should be activated (e.g. <c>--sql</c> present for SqlTransformerFactory).
    /// </summary>
    bool IsApplicable(string[] branchArgs);

    /// <summary>
    /// Creates the transformer from the branch arguments.
    /// <paramref name="ctx"/> carries the logical→physical alias map built by the orchestrator
    /// for fan-out scenarios; implementations use it to resolve physical channel aliases
    /// for registry lookup without needing to know the internal <c>__fan_N</c> convention.
    /// </summary>
    IStreamTransformer Create(string[] branchArgs, BranchChannelContext ctx, IServiceProvider serviceProvider);

    /// <summary>
    /// Returns <c>true</c> if the given YAML-hydrated job selects this transformer.
    /// By convention the factory's <see cref="ComponentName"/> is the <c>provider-options</c>
    /// key (e.g. <c>sql</c>, <c>merge</c>), so the default implementation matches on that.
    /// Override only if a factory's YAML activation differs from that convention.
    /// </summary>
    bool IsApplicable(JobDefinition job) => job.ProviderOptions?.ContainsKey(ComponentName) == true;

    /// <summary>
    /// Creates the transformer from a YAML-hydrated <see cref="JobDefinition"/> — the structured
    /// counterpart of <see cref="Create(string[], BranchChannelContext, IServiceProvider)"/>.
    /// Reads <c>From</c>/<c>Ref</c> and <c>ProviderOptions[ComponentName]</c> directly instead of
    /// parsing CLI tokens. <paramref name="ctx"/> supplies the same logical→physical alias map.
    /// </summary>
    IStreamTransformer CreateFromJob(JobDefinition job, BranchChannelContext ctx, IServiceProvider serviceProvider);

    /// <summary>Minimum number of streaming sources required (declared via <c>--from</c>).</summary>
    int MinStreams { get; }

    /// <summary>Maximum number of streaming sources allowed (-1 = unlimited).</summary>
    int MaxStreams { get; }

    /// <summary>Minimum number of materialized lookups required (declared via <c>--ref</c>).</summary>
    int MinLookups { get; }

    /// <summary>Maximum number of materialized lookups allowed (-1 = unlimited).</summary>
    int MaxLookups { get; }

    /// <summary>
    /// CLI flags that activate this processor, with their arity.
    /// Tuple: (flagName, isBoolean). Example: [("--sql", false)], [("--merge", true)].
    /// Used by the CLI layer to register the correct arity in FlagRegistry — no CLI types here.
    /// </summary>
    IReadOnlyList<(string Flag, bool IsBoolean)> CliTriggerFlags { get; }

    /// <summary>
    /// Exports the processor activation from CLI branch args into the canonical
    /// provider-options payload consumed by <see cref="CreateFromJob"/> (the YAML path).
    /// Used by --export-job so CLI → YAML → run preserves stream processors.
    /// Returns null when this factory is not activated by the given args; an empty
    /// dictionary is a valid marker for parameterless processors.
    /// </summary>
    Dictionary<string, object?>? ExportToProviderOptions(string[] branchArgs) => null;

    /// <summary>
    /// One sentence saying what this processor does, for the catalogue a caller discovers it by.
    /// Empty when the processor says nothing of itself.
    /// </summary>
    string Description => string.Empty;

    /// <summary>
    /// What a caller writing this processor's YAML needs beyond the grammar every processor shares:
    /// the options under its <c>provider-options</c> key and the rules of the engine it runs.
    /// Plain lines, no markup; empty when there is nothing to add.
    /// </summary>
    string UsageNotes => string.Empty;

    /// <summary>
    /// Whether the processor may need rows of the branches it reads before it knows its schema (a SQL step drains
    /// its references before its query is prepared). A branch of such a processor, and every branch that reads one,
    /// directly or through others, is judged by <c>--merge</c> when the merge reaches it, never at its open
    /// (<see cref="BranchChannelContext.SchemaFollowsRows"/>).
    /// </summary>
    bool SchemaFollowsRows => false;
}
