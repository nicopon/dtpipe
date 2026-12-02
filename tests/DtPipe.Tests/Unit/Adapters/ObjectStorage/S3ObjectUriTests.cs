using System;
using DtPipe.Adapters.S3;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class S3ObjectUriTests
{
    [Theory]
    [InlineData("s3://bucket/data.parquet", "bucket", "data.parquet", ".parquet", "s3://bucket/data.parquet")]
    [InlineData("S3A://bucket/a/b.c/Data.CSV", "bucket", "a/b.c/Data.CSV", ".csv", "s3a://bucket/a/b.c/Data.CSV")]
    [InlineData("s3://bucket/dir.v2/noext", "bucket", "dir.v2/noext", "", "s3://bucket/dir.v2/noext")]
    public void Parses_The_Bucket_Key_And_Extension(
        string input, string bucket, string key, string extension, string display)
    {
        var uri = S3ObjectUri.Parse(input);

        Assert.Equal(bucket, uri.Bucket);
        Assert.Equal(key, uri.Key);
        Assert.Equal(extension, uri.Extension);
        Assert.Equal(display, uri.DisplayUri);
        Assert.False(uri.HasGlob);
    }

    [Theory]
    [InlineData("s3://bucket/dt=*/part.parquet")]
    [InlineData("s3://bucket/part-?.csv")]
    public void Recognises_A_Glob_Key(string input)
        => Assert.True(S3ObjectUri.Parse(input).HasGlob);

    [Fact]
    public void Another_Key_Keeps_The_Bucket_And_Takes_Its_Own_Extension()
    {
        var uri = S3ObjectUri.Parse("s3://bucket/in/*.parquet").WithKey("in/a.jsonl");

        Assert.Equal("bucket", uri.Bucket);
        Assert.Equal(".jsonl", uri.Extension);
        Assert.Equal("s3://bucket/in/a.jsonl", uri.DisplayUri);
    }

    [Theory]
    [InlineData("")]
    [InlineData("bucket/data.parquet")]
    [InlineData("s3://bucket")]
    [InlineData("s3://bucket/")]
    [InlineData("s3:///data.parquet")]
    [InlineData("s3://my bucket/data.parquet")]
    [InlineData("gs://bucket/data.parquet")]
    [InlineData("azure://container/data.parquet")]
    public void Refuses_What_Is_Not_An_S3_Location(string input)
        => Assert.False(S3ObjectUri.TryParse(input, out _));

    [Fact]
    public void A_Refusal_Names_The_Expected_Shape()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => S3ObjectUri.Parse("gs://bucket/key.parquet"));

        Assert.Contains("s3://<bucket>/<key>", ex.Message);
    }
}
