using System;
using System.Threading;
using System.Threading.Tasks;
using Azure;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using DtPipe.Adapters.Azure;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class BlockBlobWriteStreamTests
{
    [Fact]
    public async Task Commit_After_Dispose_Returns_When_Already_Committed()
    {
        var client = new Mock<BlockBlobClient>();
        client.Setup(c => c.CommitBlockListAsync(
                It.IsAny<System.Collections.Generic.IEnumerable<string>>(),
                It.IsAny<BlobHttpHeaders>(),
                It.IsAny<System.Collections.Generic.IDictionary<string, string>>(),
                It.IsAny<BlobRequestConditions>(),
                It.IsAny<AccessTier?>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(Mock.Of<Response<BlobContentInfo>>());
        var stream = new BlockBlobWriteStream(client.Object, "az://c/k", s => s ?? string.Empty);

        await stream.CommitAsync();
        await stream.DisposeAsync();
        await stream.CommitAsync();

        client.Verify(c => c.CommitBlockListAsync(
            It.IsAny<System.Collections.Generic.IEnumerable<string>>(),
            It.IsAny<BlobHttpHeaders>(),
            It.IsAny<System.Collections.Generic.IDictionary<string, string>>(),
            It.IsAny<BlobRequestConditions>(),
            It.IsAny<AccessTier?>(),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task Commit_After_Dispose_Without_Prior_Commit_Throws()
    {
        var client = new Mock<BlockBlobClient>();
        var stream = new BlockBlobWriteStream(client.Object, "az://c/k", s => s ?? string.Empty);

        await stream.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await stream.CommitAsync());
    }
}
