using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;

namespace DtPipe.Core.Models;

/// <summary>
/// Central job definition for export configuration, hydrated from CLI or YAML.
/// Adapter-specific fields (Query, Table, Strategy, Key, hooks, schema persistence)
/// are handled directly by OptionBinder.BindCli → adapter option POCOs (CLI path)
/// or OptionBinder.BindYaml ← ProviderOptions (YAML path).
/// </summary>
public record JobDefinition
{
    public string? Input { get; init; }
    public string? Output { get; init; }
    public int BatchSize { get; init; } = PipelineOptions.DefaultBatchSize;
    public long MaxBatchBytes { get; init; } = 0;
    public int Limit { get; init; } = 0;
    public bool NoStats { get; init; } = false;
    public int DryRunCount { get; init; } = 0;

    /// <summary>Materialise this branch's output in the session store (--checkpoint).</summary>
    public string? Checkpoint { get; init; }

    /// <summary>Resume this branch from a stored checkpoint instead of its input (--from-checkpoint).</summary>
    public string? FromCheckpoint { get; init; }

    /// <summary>Where to write the schema this branch produces (--contract-save).</summary>
    public string? ContractSave { get; init; }

    /// <summary>Read this branch's schema from a contract instead of a source (--from-contract).</summary>
    public string? FromContract { get; init; }

    /// <summary>The schema this branch declares for its source, a contract or a <c>.dtschema</c> file (--schema-load).</summary>
    public string? SchemaLoad { get; init; }

    /// <summary>How far the source may differ from <see cref="SchemaLoad"/> (--schema-load-mode); null for the default.</summary>
    public string? SchemaLoadMode { get; init; }

    /// <summary>Session the checkpoints belong to (--session); null lets the precedence chain decide.</summary>
    public string? Session { get; init; }
    public string? MetricsPath { get; init; }

    public double SamplingRate { get; init; } = 1.0;
    public int? SamplingSeed { get; init; }

    public string? Prefix { get; init; }

    // Incremental loading
    public string? Cursor { get; init; }
    public string? State { get; init; }

    public List<TransformerConfig>? Transformers { get; init; }

    // Routing/DAG Properties
    public string[] Ref { get; init; } = Array.Empty<string>();
    public string? From { get; set; }

    /// <summary>Provider-specific options. Keyed by provider name (e.g. 'oracle-writer').</summary>
    public Dictionary<string, Dictionary<string, object?>>? ProviderOptions { get; init; }

    /// <summary>
    /// The parameters the branch declares, keyed by name, carried as written so that a job written back keeps them. The loader
    /// judges them on the job's text, before any interpolation, by the one rule of <c>DtPipe.Jobs</c>'s <c>ParameterValues</c>.
    /// </summary>
    public Dictionary<string, Dictionary<string, object?>>? Parameters { get; init; }

    /// <summary>
    /// The value each parameter declared with no cursor marker by the branches linked to this one (through <c>from</c>, <c>ref</c> or a
    /// cursor token that reads a state file one of them keeps, either way) takes in this run, given or its default: set by the loader on
    /// each branch of a job read to run, never read from a job file nor written to one. A branch that keeps a cursor writes them in the
    /// entry of <see cref="CursorKey"/>, and a run that gives other values is refused the entry. A value marked <c>shared</c> is neither
    /// here nor in the key.
    /// </summary>
    public IReadOnlyDictionary<string, string>? ResolvedParameters { get; init; }

    /// <summary>
    /// The value each parameter declared <c>cursor: per-value</c> by the branches linked to this one takes in this run, a default
    /// counting as a value: the key of the entry of its state file a branch that keeps a cursor reads and writes, empty when no such
    /// parameter is declared. Set by the loader beside <see cref="ResolvedParameters"/>; none on a command line.
    /// </summary>
    public IReadOnlyDictionary<string, string>? CursorKey { get; init; }
}

