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
    [InlineData("az://user:Sup3rS3cret@container/blob.parquet")]
    [InlineData("abfss://user:Sup3rS3cret@acct.dfs.core.windows.net/blob.parquet")]
    public void Parse_Refuses_Credentials_In_The_Container_Without_Printing_Them(string raw)
    {
        var ex = Assert.Throws<InvalidOperationException>(() => AzureBlobUri.Parse(raw));

        Assert.DoesNotContain("Sup3rS3cret", ex.Message);
        Assert.Contains("never in the location", ex.Message);
    }

    [Theory]
    [InlineData("az://container/dt=*/part-*.parquet", true)]
    [InlineData("az://container/a/b/file.parquet", false)]
    public void HasGlob_Reflects_Wildcards(string raw, bool expectedHasGlob)
        => Assert.Equal(expectedHasGlob, AzureBlobUri.Parse(raw).HasGlob);

    [Theory]
    [InlineData("az://container/dt=*/part-*.csv", "dt=1/part-0.tsv", "az://container/dt=1/part-0.tsv", ".tsv")]
    [InlineData("abfss://fs@acct.dfs.core.windows.net/a/*.parquet", "a/x.parquet", "abfss://fs@acct.dfs.core.windows.net/a/x.parquet", ".parquet")]
    public void WithKey_Rebuilds_DisplayUri_And_Extension(string raw, string key, string display, string extension)
    {
        var uri = AzureBlobUri.Parse(raw).WithKey(key);

        Assert.Equal(display, uri.DisplayUri);
        Assert.Equal(extension, uri.Extension);
    }

    [Theory]
    [InlineData("myaccount.dfs.core.windows.net", "https://myaccount.blob.core.windows.net/")]
    [InlineData("onelake.dfs.fabric.microsoft.com", "https://onelake.blob.fabric.microsoft.com/")]
    [InlineData("acct.privatelink.dfs.core.windows.net", "https://acct.privatelink.blob.core.windows.net/")]
    [InlineData("dfs.dfs.core.windows.net", "https://dfs.blob.core.windows.net/")]
    public void TranslateDfsHostToBlobServiceUri_Replaces_Last_Dfs_Label_With_Blob(string host, string expected)
        => Assert.Equal(expected, AzureBlobUri.TranslateDfsHostToBlobServiceUri(host).ToString());

    [Fact]
    public void TranslateDfsHostToBlobServiceUri_Refuses_Host_Without_Dfs_Label()
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => AzureBlobUri.TranslateDfsHostToBlobServiceUri("myaccount.blob.core.windows.net"));

        Assert.Contains("dfs", ex.Message);
    }
}
