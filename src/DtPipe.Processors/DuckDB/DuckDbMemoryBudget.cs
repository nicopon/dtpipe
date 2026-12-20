namespace DtPipe.Processors.DuckDB;

/// <summary>
/// Computes DuckDB memory and reference-spill budgets from the memory limit the runtime reports
/// (container cgroup quota when running in a container, host RAM otherwise).
/// </summary>
public static class DuckDbMemoryBudget
{
    public const string MaxRunsVariable = "DTPIPE_MAX_RUNS";
    public const long HostAndRuntimeReserveBytes = 300L * 1024 * 1024;
    public const long MinMemoryLimitBytes = 64L * 1024 * 1024;
    private const long MaxShareNumerator = 6;
    private const long MaxShareDenominator = 10;

    /// <summary>
    /// Reads the configured fragment concurrency for the current container from <see cref="MaxRunsVariable"/>,
    /// returning at least <c>1</c>.
    /// </summary>
    public static int ConfiguredConcurrency()
    {
        var raw = Environment.GetEnvironmentVariable(MaxRunsVariable);
        return int.TryParse(raw, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var parsed)
            ? Math.Max(1, parsed)
            : 1;
    }

    /// <summary>
    /// Computes the DuckDB <c>memory_limit</c> in bytes, reserving headroom for the host process,
    /// .NET runtime, and Arrow buffers, capped at 60% of <paramref name="totalAvailableBytes"/>, and
    /// divided across <paramref name="concurrentRuns"/> sharing the container.
    /// Returns <c>null</c> when the reported budget is non-positive.
    /// </summary>
    public static long? ComputeMemoryLimitBytes(long totalAvailableBytes, int concurrentRuns = 1)
    {
        if (totalAvailableBytes <= 0)
            return null;

        var slots = Math.Max(1, concurrentRuns);
        var afterReserve = totalAvailableBytes - HostAndRuntimeReserveBytes;
        var capped = (totalAvailableBytes / MaxShareDenominator) * MaxShareNumerator;
        var sharedPool = Math.Min(afterReserve, capped);
        var perSlot = sharedPool > 0 ? sharedPool / slots : 0;
        var target = Math.Max(MinMemoryLimitBytes, perSlot);
        return Math.Max(1L, Math.Min(totalAvailableBytes, target));
    }

    /// <summary>
    /// Formats a byte budget in decimal megabytes (<c>1_000_000</c> bytes), matching DuckDB's <c>MB</c> unit parsing.
    /// </summary>
    public static long ToMegabytes(long bytes) => Math.Max(1L, bytes / 1_000_000L);

    /// <summary>
    /// Computes the DuckDB <c>memory_limit</c> formatted in decimal megabytes (<c>1_000_000</c> bytes),
    /// matching DuckDB's <c>MB</c> unit parsing.
    /// </summary>
    public static long? ComputeMemoryLimitMb(long totalAvailableBytes, int concurrentRuns = 1)
        => ComputeMemoryLimitBytes(totalAvailableBytes, concurrentRuns) is { } b ? ToMegabytes(b) : null;

    /// <summary>
    /// Byte threshold above which a drained <c>--ref</c> source is materialized into a DuckDB
    /// <c>TEMP TABLE</c> (eligible to spill to <c>temp_directory</c>) and its Arrow batches released.
    /// </summary>
    public static long RefSpillThresholdBytes(long memoryLimitBytes)
        => Math.Max(1L, memoryLimitBytes / 4);
}
