using DtPipe.Core.Options;

namespace DtPipe.Core.Models;

/// <summary>
/// F7 — canonical per-branch engine-control settings (limit/batch/sampling/dry-run/
/// metrics/prefix/cursor/state). The CLI converter derives the bundle once, from global
/// defaults overlaid by branch-local flags, and immediately folds it into the branch's job
/// through <see cref="ApplyTo"/>. Downstream the settings are read off the
/// <see cref="JobDefinition"/>; the bundle itself is the derivation step, not a second place
/// to look them up.
/// </summary>
public sealed record BranchEngineSettings(
    int Limit,
    int BatchSize,
    long MaxBatchBytes,
    double SamplingRate,
    int? SamplingSeed,
    int DryRunCount,
    bool NoStats,
    string? MetricsPath,
    string? Prefix,
    string? Cursor,
    string? State,
    // Checkpoint: materialise this branch's output in the session store (--checkpoint).
    // FromCheckpoint: read its source from the store instead of the input (--from-checkpoint).
    string? Checkpoint = null,
    string? FromCheckpoint = null,
    // ContractSave: write the schema this branch produces to a file (--contract-save).
    // FromContract: take the source schema from a contract, with no rows (--from-contract).
    string? ContractSave = null,
    string? FromContract = null)
{
    /// <summary>The schema this branch declares for its source (--schema-load).</summary>
    public string? SchemaLoad { get; init; }

    /// <summary>How far the source may differ from it (--schema-load-mode).</summary>
    public string? SchemaLoadMode { get; init; }

    public static BranchEngineSettings Default { get; }
        = new(Limit: 0, BatchSize: PipelineOptions.DefaultBatchSize, MaxBatchBytes: 0, SamplingRate: 1.0, SamplingSeed: null,
              DryRunCount: 0, NoStats: false, MetricsPath: null, Prefix: null,
              Cursor: null, State: null);

    /// <summary>Applies these settings onto a job definition (single derivation point).</summary>
    public JobDefinition ApplyTo(JobDefinition job) => job with
    {
        Limit = Limit,
        BatchSize = BatchSize,
        MaxBatchBytes = MaxBatchBytes,
        SamplingRate = SamplingRate,
        SamplingSeed = SamplingSeed,
        DryRunCount = DryRunCount,
        NoStats = NoStats || job.NoStats,
        MetricsPath = MetricsPath ?? job.MetricsPath,
        Prefix = Prefix ?? job.Prefix,
        Cursor = Cursor ?? job.Cursor,
        State = State ?? job.State,
        Checkpoint = Checkpoint ?? job.Checkpoint,
        FromCheckpoint = FromCheckpoint ?? job.FromCheckpoint,
        ContractSave = ContractSave ?? job.ContractSave,
        FromContract = FromContract ?? job.FromContract,
        SchemaLoad = SchemaLoad ?? job.SchemaLoad,
        SchemaLoadMode = SchemaLoadMode ?? job.SchemaLoadMode,
    };
}
