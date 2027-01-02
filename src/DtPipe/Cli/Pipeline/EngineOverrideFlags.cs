namespace DtPipe.Cli.Pipeline;

/// <summary>
/// The engine controls a command line may give for every branch: beside <c>--job</c>, where
/// <c>PipelineToJobConverter</c> applies them to the loaded job, and before the first branch of a line.
/// The lexer refuses any other flag of a branch beside <c>--job</c>, since a job file is the source of the
/// branches and a flag the conversion does not read would be dropped in silence; before a line's first
/// branch, any other flag is that branch's own. A flag is listed only when the conversion reads it.
/// <c>--metrics-path</c>, <c>--dry-run</c>, <c>--session</c>, <c>--bind-compression</c>,
/// <c>--bind-compression-level</c> and <c>--edges-only</c> are flags of the whole command line,
/// which no branch ever holds; the others are flags of a branch.
/// </summary>
public static class EngineOverrideFlags
{
    public static readonly IReadOnlyList<string> All =
    [
        "--limit", "--batch-size", "--max-batch-bytes", "--metrics-path",
        "--cursor", "--state", "--sampling-rate", "--sampling-seed",
        "--prefix", "--dry-run", "--session", "--bind-compression", "--bind-compression-level",
        "--edges-only",
    ];
}
