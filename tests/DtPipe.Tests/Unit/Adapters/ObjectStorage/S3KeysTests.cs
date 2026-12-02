using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using DtPipe.Adapters.S3;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class S3KeysTests
{
    private static Mock<IAmazonS3> Store(List<ListObjectsV2Request> requests, params ListObjectsV2Response[] pages)
    {
        var client = new Mock<IAmazonS3>(MockBehavior.Strict);
        client.Setup(c => c.ListObjectsV2Async(It.IsAny<ListObjectsV2Request>(), It.IsAny<CancellationToken>()))
            .Returns((ListObjectsV2Request r, CancellationToken _) =>
            {
                requests.Add(r);
                return Task.FromResult(pages[requests.Count - 1]);
            });
        return client;
    }

    private static ListObjectsV2Response Page(string? next, params string[] keys) => new()
    {
        S3Objects = keys.Select(k => new S3Object { Key = k }).ToList(),
        IsTruncated = next is not null,
        NextContinuationToken = next,
    };

    private static Task<IReadOnlyList<string>> List(Mock<IAmazonS3> client, string uri)
        => S3Keys.ListAsync(
            client.Object, S3ObjectUri.Parse(uri), text => (text ?? "").Replace("SECRET", "***"), CancellationToken.None);

    [Fact]
    public async Task Every_Page_Is_Read_And_The_Matches_Come_In_Ordinal_Order()
    {
        var requests = new List<ListObjectsV2Request>();
        var client = Store(
            requests,
            Page("page-2", "in/dt=2/part-b.csv", "in/dt=2/other.txt"),
            Page(null, "in/dt=10/part-a.csv", "in/dt=1/sub/part-c.csv", "in/dt=1/part-Z.csv"));

        var keys = await List(client, "s3://bucket/in/dt=*/part-*.csv");

        Assert.Equal(["in/dt=1/part-Z.csv", "in/dt=10/part-a.csv", "in/dt=2/part-b.csv"], keys);
        Assert.Equal([null, "page-2"], requests.Select(r => r.ContinuationToken));
        Assert.All(requests, r =>
        {
            Assert.Equal("bucket", r.BucketName);
            Assert.Equal("in/dt=", r.Prefix);
        });
    }

    [Fact]
    public async Task A_Pattern_That_Starts_With_A_Wildcard_Lists_Without_A_Prefix()
    {
        var requests = new List<ListObjectsV2Request>();
        var client = Store(requests, Page(null, "a.csv"));

        await List(client, "s3://bucket/*.csv");

        Assert.Null(Assert.Single(requests).Prefix);
    }

    [Fact]
    public async Task Nothing_Matching_Is_Refused_Naming_The_Location()
    {
        // The SDK leaves the collection of an empty listing null.
        var client = Store(new(), new ListObjectsV2Response { IsTruncated = false });

        var ex = await Assert.ThrowsAsync<FileNotFoundException>(() => List(client, "s3://bucket/in/*.csv"));

        Assert.Equal("No object matches 's3://bucket/in/*.csv'.", ex.Message);
    }

    [Fact]
    public async Task A_Truncated_Page_Without_A_Token_Is_A_Fault_Not_An_Endless_Listing()
    {
        var client = Store(new(), new ListObjectsV2Response { IsTruncated = true });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => List(client, "s3://bucket/in/*.csv"));

        Assert.Contains("continuation token", ex.Message);
    }

    [Fact]
    public async Task A_Cancelled_Listing_Is_A_Cancellation_Whatever_The_Exception_That_Surfaces()
    {
        using var run = new CancellationTokenSource();
        var client = new Mock<IAmazonS3>();
        client.Setup(c => c.ListObjectsV2Async(It.IsAny<ListObjectsV2Request>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                run.Cancel();
                throw new IOException("closed");
            });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => S3Keys.ListAsync(client.Object, S3ObjectUri.Parse("s3://bucket/in/*.csv"), text => text ?? "", run.Token));
    }

    [Fact]
    public async Task A_Failing_Listing_Is_Redacted_And_Carries_No_Inner_Exception()
    {
        var client = new Mock<IAmazonS3>();
        client.Setup(c => c.ListObjectsV2Async(It.IsAny<ListObjectsV2Request>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonS3Exception("denied for SECRET"));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => List(client, "s3://bucket/in/*.csv"));

        Assert.Equal("Failed to list 's3://bucket/in/*.csv': denied for ***", ex.Message);
        Assert.Null(ex.InnerException);
    }
}
