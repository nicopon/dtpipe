using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Common;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class AzureRangedObjectTests
{
    private static readonly ETag Version = new("\"0x8DC1\"");

    private static Mock<BlobClient> Blob(byte[] content, ETag served, Action<BlobDownloadOptions>? seen = null)
    {
        var blob = new Mock<BlobClient>();
        blob.Setup(b => b.GetPropertiesAsync(It.IsAny<BlobRequestConditions>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Response.FromValue(BlobsModelFactory.BlobProperties(contentLength: content.Length, eTag: Version), Mock.Of<Response>()));
        blob.Setup(b => b.DownloadStreamingAsync(It.IsAny<BlobDownloadOptions>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((BlobDownloadOptions options, CancellationToken _) =>
            {
                seen?.Invoke(options);
                var offset = (int)options.Range.Offset;
                var length = (int)options.Range.Length!.Value;
                var details = BlobsModelFactory.BlobDownloadDetails(contentLength: length, eTag: served);
                var result = BlobsModelFactory.BlobDownloadStreamingResult(new MemoryStream(content, offset, length), details);
                return Response.FromValue(result, Mock.Of<Response>());
            });
        return blob;
    }

    [Fact]
    public async Task A_Range_Asks_For_The_Version_Its_Head_Named()
    {
        var content = new byte[] { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
        BlobDownloadOptions? asked = null;
        var source = new AzureRangedObject(Blob(content, Version, options => asked = options).Object);

        var head = await source.HeadAsync(default);
        var destination = new byte[4];
        await source.ReadRangeAsync(head, 3, destination, default);

        Assert.Equal(new ObjectHead(10, Version.ToString()), head);
        Assert.Equal([3, 4, 5, 6], destination);
        Assert.Equal(new HttpRange(3, 4), asked!.Range);
        Assert.Equal(Version, asked.Conditions.IfMatch);
    }

    [Fact]
    public async Task A_Response_Of_Another_Version_Is_A_Change_Of_The_Blob()
    {
        var source = new AzureRangedObject(Blob(new byte[10], new ETag("\"0x8DC2\"")).Object);

        await Assert.ThrowsAsync<ObjectChangedException>(
            () => source.ReadRangeAsync(new ObjectHead(10, Version.ToString()), 0, new byte[4], default));
    }

    [Theory]
    [InlineData(412)]
    [InlineData(404)]
    [InlineData(416)]
    public async Task A_Refused_Condition_Or_A_Blob_Gone_Is_A_Change_Of_The_Blob(int status)
    {
        var blob = new Mock<BlobClient>();
        blob.Setup(b => b.DownloadStreamingAsync(It.IsAny<BlobDownloadOptions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new RequestFailedException(status, "refused"));
        var source = new AzureRangedObject(blob.Object);

        await Assert.ThrowsAsync<ObjectChangedException>(
            () => source.ReadRangeAsync(new ObjectHead(10, Version.ToString()), 0, new byte[4], default));
    }
}
