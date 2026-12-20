namespace DtPipe.Processors.DuckDB;

/// <summary>
/// Computes DuckDB memory and reference-spill budgets from the memory limit the runtime reports
/// (container cgroup quota when running in a container, host RAM otherwise).
/// </summary>
public static class DuckDbMemoryBudget
{
    public const long HostAndRuntimeReserveBytes = 300L * 1024 * 1024;
    public const long MinMemoryLimitBytes = 64L * 1024 * 1024;
    private const long MaxShareNumerator = 6;
    private const long MaxShareDenominator = 10;

    /// <summary>
    /// Computes the DuckDB <c>memory_limit</c> in bytes, reserving headroom for the host process,
    /// .NET runtime, and Arrow buffers, capped at 60% of <paramref name="totalAvailableBytes"/>.
    /// Returns <c>null</c> when the reported budget is non-positive.
    /// </summary>
    public static long? ComputeMemoryLimitBytes(long totalAvailableBytes)
    {
        if (totalAvailableBytes <= 0)
            return null;

        var afterReserve = totalAvailableBytes - HostAndRuntimeReserveBytes;
        var capped = (totalAvailableBytes / MaxShareDenominator) * MaxShareNumerator;
        var target = Math.Max(MinMemoryLimitBytes, Math.Min(afterReserve, capped));
        return Math.Max(1L, Math.Min(totalAvailableBytes, target));
    }

    /// <summary>
    /// Computes the DuckDB <c>memory_limit</c> formatted in decimal megabytes (<c>1_000_000</c> bytes),
    /// matching DuckDB's <c>MB</c> unit parsing.
    /// </summary>
    public static long? ComputeMemoryLimitMb(long totalAvailableBytes)
    {
        var bytes = ComputeMemoryLimitBytes(totalAvailableBytes);
        return bytes is { } b ? Math.Max(1L, b / 1_000_000L) : null;
    }

    /// <summary>
    /// Byte threshold above which a drained <c>--ref</c> source is materialized into a DuckDB
    /// <c>TEMP TABLE</c> (eligible to spill to <c>temp_directory</c>) and its Arrow batches released.
    /// </summary>
    public static long RefSpillThresholdBytes(long memoryLimitBytes)
        => Math.Max(1L, memoryLimitBytes / 4);
}
