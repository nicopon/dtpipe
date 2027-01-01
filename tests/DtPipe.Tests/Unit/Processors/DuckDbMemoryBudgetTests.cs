using DtPipe.Processors.DuckDB;
using Xunit;

namespace DtPipe.Tests.Unit.Processors;

public class DuckDbMemoryBudgetTests
{
    private const long MiB = 1024L * 1024;
    private const long GiB = 1024L * MiB;

    private static long Megabytes(long totalAvailableBytes, int concurrentRuns = 1)
        => DuckDbMemoryBudget.ToMegabytes(DuckDbMemoryBudget.ComputeMemoryLimitBytes(totalAvailableBytes, concurrentRuns)!.Value);

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Non_Positive_Memory_Returns_Null(long totalAvailableBytes)
    {
        Assert.Null(DuckDbMemoryBudget.ComputeMemoryLimitBytes(totalAvailableBytes));
    }

    [Fact]
    public void Small_Container_Reserves_Host_And_Runtime_Headroom()
    {
        // 512 MiB - 300 MiB reserve = 212 MiB (~222 MB decimal).
        Assert.Equal(222L, Megabytes(512 * MiB));
        Assert.Equal(212 * MiB, DuckDbMemoryBudget.ComputeMemoryLimitBytes(512 * MiB));
    }

    [Theory]
    [InlineData(1 * GiB, 644)]
    [InlineData(2 * GiB, 1288)]
    [InlineData(8 * GiB, 5153)]
    public void Larger_Hosts_Are_Capped_At_Sixty_Percent(long totalAvailableBytes, long expectedMb)
    {
        Assert.Equal(expectedMb, Megabytes(totalAvailableBytes));
    }

    [Fact]
    public void Floor_Is_Applied_When_Reserve_Would_Exhaust_Budget()
    {
        Assert.Equal(64 * MiB, DuckDbMemoryBudget.ComputeMemoryLimitBytes(256 * MiB));
        Assert.Equal(32 * MiB, DuckDbMemoryBudget.ComputeMemoryLimitBytes(32 * MiB));
    }

    [Fact]
    public void Ref_Spill_Threshold_Is_One_Quarter_Of_Limit()
    {
        Assert.Equal(53 * MiB, DuckDbMemoryBudget.RefSpillThresholdBytes(212 * MiB));
        Assert.Equal(1L, DuckDbMemoryBudget.RefSpillThresholdBytes(0));
    }

    [Fact]
    public void Concurrent_Runs_Divide_The_Shared_Container_Pool()
    {
        // 1 GiB * 60% = 644.245 MB shared pool; divided by 4 = 161 MB.
        Assert.Equal(161L, Megabytes(1 * GiB, concurrentRuns: 4));
        // 512 MiB - 300 MiB = 212 MiB shared pool; 212 / 4 = 53 MiB -> floored at 64 MiB.
        Assert.Equal(64 * MiB, DuckDbMemoryBudget.ComputeMemoryLimitBytes(512 * MiB, concurrentRuns: 4));
    }
}
