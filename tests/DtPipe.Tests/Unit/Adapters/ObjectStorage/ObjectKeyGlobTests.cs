using DtPipe.Adapters.Common;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class ObjectKeyGlobTests
{
    [Theory]
    [InlineData("dt=*/part-*.parquet", "dt=", true)]
    [InlineData("*.csv", "", true)]
    [InlineData("a/b/file.parquet", "a/b/file.parquet", false)]
    public void Prefix_And_HasWildcard_Reflect_Wildcards(string key, string expectedPrefix, bool expectedHasWildcard)
    {
        Assert.Equal(expectedHasWildcard, ObjectKeyGlob.HasWildcard(key));
        Assert.Equal(expectedPrefix, new ObjectKeyGlob(key).Prefix);
    }

    [Theory]
    [InlineData("dt=2026-01/part-0.parquet", "dt=*/part-*.parquet", true)]
    [InlineData("dt=2026-01/sub/part-0.parquet", "dt=*/part-*.parquet", false)]
    [InlineData("dt=2026-01/sub/part-0.parquet", "dt=**/part-*.parquet", true)]
    [InlineData("part-a.csv", "part-?.csv", true)]
    [InlineData("part-ab.csv", "part-?.csv", false)]
    [InlineData("part-a.csv", "part-?xcsv", false)]
    public void IsMatch_Follows_Segment_And_Wildcard_Rules(string key, string pattern, bool expected)
        => Assert.Equal(expected, new ObjectKeyGlob(pattern).IsMatch(key));
}
