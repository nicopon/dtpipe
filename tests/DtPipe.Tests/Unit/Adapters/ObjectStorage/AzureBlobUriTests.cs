using System;
using DtPipe.Adapters.Azure;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class AzureBlobUriTests
{
    [Theory]
    [InlineData("azure://container/blob.parquet", "azure", "container", null, "blob.parquet", ".parquet")]
    [InlineData("az://container/a/b/c.csv", "az", "container", null, "a/b/c.csv", ".csv")]
    [InlineData("abfss://fs@acct.dfs.core.windows.net/dir/data.jsonl", "abfss", "fs", "acct.dfs.core.windows.net", "dir/data.jsonl", ".jsonl")]
    public void Parse_Extracts_Container_Host_Key_And_Extension(
        string raw,
        string expectedScheme,
        string expectedContainer,
        string? expectedHost,
        string expectedKey,
        string expectedExtension)
    {
        var uri = AzureBlobUri.Parse(raw);

        Assert.Equal(expectedScheme, uri.Scheme);
        Assert.Equal(expectedContainer, uri.Container);
        Assert.Equal(expectedHost, uri.Host);
        Assert.Equal(expectedKey, uri.Key);
        Assert.Equal(expectedExtension, uri.Extension);
    }

    [Theory]
    [InlineData("azure://container")]
    [InlineData("az://container/")]
    [InlineData("abfss://acct.dfs.core.windows.net/blob.parquet")]
    [InlineData("abfss://@acct.dfs.core.windows.net/blob.parquet")]
    [InlineData("abfss://fs@/blob.parquet")]
    [InlineData("s3://bucket/key.parquet")]
    public void TryParse_Rejects_Invalid_Or_Non_Azure_Uris(string raw)
        => Assert.False(AzureBlobUri.TryParse(raw, out _));

    [Theory]
    [InlineData("az://container/dt=*/part-*.parquet", "dt=", true)]
    [InlineData("az://container/*.csv", "", true)]
    [InlineData("az://container/a/b/file.parquet", "a/b/file.parquet", false)]
    public void GlobPrefix_And_HasGlob_Reflect_Wildcards(string raw, string expectedPrefix, bool expectedHasGlob)
    {
        var uri = AzureBlobUri.Parse(raw);

        Assert.Equal(expectedHasGlob, uri.HasGlob);
        Assert.Equal(expectedPrefix, uri.GlobPrefix());
    }

    [Theory]
    [InlineData("dt=2026-01/part-0.parquet", "dt=*/part-*.parquet", true)]
    [InlineData("dt=2026-01/sub/part-0.parquet", "dt=*/part-*.parquet", false)]
    [InlineData("dt=2026-01/sub/part-0.parquet", "dt=**/part-*.parquet", true)]
    [InlineData("part-a.csv", "part-?.csv", true)]
    [InlineData("part-ab.csv", "part-?.csv", false)]
    public void MatchesGlob_Follows_Segment_And_Wildcard_Rules(string blobName, string pattern, bool expected)
        => Assert.Equal(expected, AzureBlobUri.MatchesGlob(blobName, pattern));
}
