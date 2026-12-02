using System;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.S3;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class S3RangedObjectTests
{
    private static readonly ObjectHead Head = new(100, "\"v1\"");

    // How far the body had been read when the response was closed.
    private sealed class RecordingBody(int length) : MemoryStream(new byte[length])
    {
        public long ReadWhenClosed { get; private set; } = -1;

        protected override void Dispose(bool disposing)
        {
            if (CanRead) ReadWhenClosed = Position;
            base.Dispose(disposing);
        }
    }

    private static GetObjectResponse Response(
        int bytes, HttpStatusCode status = HttpStatusCode.PartialContent, string etag = "\"v1\"", int? announced = null) => new()
        {
            HttpStatusCode = status,
            ETag = etag,
            ContentLength = announced ?? bytes,
            ResponseStream = new MemoryStream(new byte[bytes]),
        };

    private static (S3RangedObject Object, Mock<IAmazonS3> Client) Open()
    {
        var client = new Mock<IAmazonS3>(MockBehavior.Strict);
        return (new S3RangedObject(client.Object, "bucket", "in/a.parquet"), client);
    }

    private static void Answer(Mock<IAmazonS3> client, GetObjectResponse response)
        => client.Setup(c => c.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(response);

    [Fact]
    public async Task The_Head_Gives_The_Length_And_The_ETag()
    {
        var (source, client) = Open();
        client.Setup(c => c.GetObjectMetadataAsync(It.IsAny<GetObjectMetadataRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new GetObjectMetadataResponse { ContentLength = 100, ETag = "\"v1\"" });

        Assert.Equal(Head, await source.HeadAsync(CancellationToken.None));
    }

    [Fact]
    public async Task A_Head_Without_An_ETag_Is_Refused_Since_A_Change_Could_Not_Be_Detected()
    {
        var (source, client) = Open();
        client.Setup(c => c.GetObjectMetadataAsync(It.IsAny<GetObjectMetadataRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new GetObjectMetadataResponse { ContentLength = 100 });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => source.HeadAsync(CancellationToken.None));

        Assert.Contains("no ETag", ex.Message);
    }

    [Theory]
    [InlineData("v1")]
    [InlineData("W/\"v1\"")]
    public async Task The_Same_Version_Quoted_Or_Weak_Is_Not_A_Change(string responseETag)
    {
        var (source, client) = Open();
        Answer(client, Response(10, etag: responseETag));

        await source.ReadRangeAsync(Head, 0, new byte[10], CancellationToken.None);
    }

    [Theory]
    [InlineData(HttpStatusCode.NotFound, "does not exist")]
    [InlineData(HttpStatusCode.Forbidden, "HTTP 403")]
    public async Task A_Refused_Head_Names_The_Status(HttpStatusCode status, string expected)
    {
        var (source, client) = Open();
        client.Setup(c => c.GetObjectMetadataAsync(It.IsAny<GetObjectMetadataRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonS3Exception("Error making request") { StatusCode = status });

        var ex = await Assert.ThrowsAnyAsync<Exception>(() => source.HeadAsync(CancellationToken.None));

        Assert.Contains(expected, ex.Message);
        Assert.Null(ex.InnerException);
    }

    [Fact]
    public async Task A_Range_Asks_For_Its_Bytes_Of_The_Pinned_Version()
    {
        var (source, client) = Open();
        GetObjectRequest? sent = null;
        client.Setup(c => c.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .Callback<GetObjectRequest, CancellationToken>((r, _) => sent = r)
            .ReturnsAsync(Response(10));

        await source.ReadRangeAsync(Head, 20, new byte[10], CancellationToken.None);

        Assert.Equal("bucket", sent!.BucketName);
        Assert.Equal("in/a.parquet", sent.Key);
        Assert.Equal((20L, 29L), (sent.ByteRange.Start, sent.ByteRange.End));
        Assert.Equal("\"v1\"", sent.EtagToMatch);
    }

    [Theory]
    [InlineData(HttpStatusCode.PreconditionFailed)]
    [InlineData(HttpStatusCode.NotFound)]
    [InlineData(HttpStatusCode.RequestedRangeNotSatisfiable)]
    public async Task A_Version_The_Store_No_Longer_Serves_Is_A_Change(HttpStatusCode status)
    {
        var (source, client) = Open();
        client.Setup(c => c.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonS3Exception("changed") { StatusCode = status });

        await Assert.ThrowsAsync<ObjectChangedException>(
            () => source.ReadRangeAsync(Head, 0, new byte[10], CancellationToken.None));
    }

    [Fact]
    public async Task Another_ETag_On_The_Response_Is_A_Change()
    {
        var (source, client) = Open();
        Answer(client, Response(10, etag: "\"v2\""));

        await Assert.ThrowsAsync<ObjectChangedException>(
            () => source.ReadRangeAsync(Head, 0, new byte[10], CancellationToken.None));
    }

    [Theory]
    [InlineData(HttpStatusCode.OK, 100)]
    [InlineData(HttpStatusCode.OK, 10)]
    [InlineData(HttpStatusCode.PartialContent, 5)]
    public async Task A_Store_That_Ignores_The_Range_Is_Refused_Before_The_Body_Is_Read(HttpStatusCode status, int announced)
    {
        var (source, client) = Open();
        var body = new RecordingBody(announced);
        var response = Response(announced, status);
        response.ResponseStream = body;
        Answer(client, response);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => source.ReadRangeAsync(Head, 20, new byte[10], CancellationToken.None));

        Assert.Contains("did not honour the byte range", ex.Message);
        Assert.Equal(0, body.ReadWhenClosed);
    }

    [Fact]
    public async Task A_Whole_Object_Answered_With_200_Satisfies_A_Request_For_All_Of_It()
    {
        var (source, client) = Open();
        Answer(client, Response(100, HttpStatusCode.OK));

        await source.ReadRangeAsync(Head, 0, new byte[100], CancellationToken.None);
    }

    [Fact]
    public async Task A_Body_That_Ends_Early_Is_A_Transport_Fault()
    {
        var (source, client) = Open();
        Answer(client, Response(4, announced: 10));

        await Assert.ThrowsAnyAsync<IOException>(
            () => source.ReadRangeAsync(Head, 0, new byte[10], CancellationToken.None));
    }
}
