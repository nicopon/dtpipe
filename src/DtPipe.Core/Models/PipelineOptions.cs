using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Core.Models;

/// <summary>
/// Universal pipeline execution controls — independent of any specific adapter.
/// Adapter-specific flags (schema validation, hooks, query, key, table, strategy, schema persistence)
/// live in their respective options classes and are accessed via ISchemaValidationAware, IHookAware,
/// ISchemaPersistenceAware, IQueryAwareOptions, IKeyAwareOptions.
/// </summary>
public sealed record PipelineOptions : IOptionSet
{
    public static string Prefix => "global";
    public static string DisplayName => "Global Options";

    public const int DefaultBatchSize = 32_768;

    [ComponentOption("--batch-size", Aliases = new[] { "-b" }, Description = "Batch size for processing")]
    public int BatchSize { get; init; } = DefaultBatchSize;

    [ComponentOption("--max-batch-bytes", Description = "Soft byte cap per read batch; flush when either --batch-size rows or this many bytes accumulate (0 = no byte cap)")]
    public long MaxBatchBytes { get; init; } = 0;

    [ComponentOption("--limit", Description = "Max total rows to process (0 = unlimited)")]
    public int Limit { get; init; } = 0;

    [ComponentOption("--sampling-rate", Aliases = new[] { "--sample-rate" }, Description = "Sampling rate (0.0–1.0, 1.0 = all rows)")]
    public double SamplingRate { get; init; } = 1.0;

    [ComponentOption("--sampling-seed", Aliases = new[] { "--sample-seed" }, Description = "Seed for deterministic sampling")]
    public int? SamplingSeed { get; init; }

    [ComponentOption("--ignore-nulls", Description = "Skip null values in processing")]
    public bool IgnoreNulls { get; init; }

    // --- Execution controls (not CLI flags; set by LinearPipelineService from JobDefinition) ---
    public string? MetricsPath { get; init; }
    public bool NoStats { get; init; } = false;
    public int DryRunCount { get; init; } = 0;
    public string? DryRunInteractiveBranch { get; init; }

    // Incremental loading — set from JobDefinition by LinearPipelineService
    public string? Cursor { get; init; }
    public string? State { get; init; }
    /// <summary>
    /// The value each parameter declared with no cursor marker by the branches linked to this one takes in this run
    /// (<c>JobDefinition.ResolvedParameters</c>), kept in the state file beside the cursor.
    /// </summary>
    public IReadOnlyDictionary<string, string>? ResolvedParameters { get; init; }

    /// <summary>The key of the entry of the state file the cursor is kept in (<c>JobDefinition.CursorKey</c>); empty or none for the empty key.</summary>
    public IReadOnlyDictionary<string, string>? CursorKey { get; init; }

    // Materialisation — set from JobDefinition by LinearPipelineService
    public string? Checkpoint { get; init; }
    public string? FromCheckpoint { get; init; }

    /// <summary>
    /// What defines the rows this branch produces, upstream branches included — set by
    /// LinearPipelineService; the checkpoint key hashes it. Never the alias that labels the branch.
    /// </summary>
    public string? DefinitionFingerprint { get; init; }

    // Contract — set from JobDefinition by LinearPipelineService
    public string? ContractSave { get; init; }
    public string? FromContract { get; init; }

    // Declared schema of the source — set from JobDefinition by LinearPipelineService
    public string? SchemaLoad { get; init; }
    public string? SchemaLoadMode { get; init; }

    /// <summary>Where a refusal of that schema is also written as columns, for the program that started the run. Set from the command line, never from a job.</summary>
    public string? SchemaRefusal { get; init; }
    public string? Session { get; init; }
}
