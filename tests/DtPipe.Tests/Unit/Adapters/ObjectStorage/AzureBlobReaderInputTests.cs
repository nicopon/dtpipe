using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DtPipe.Adapters.Azure;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class AzureBlobReaderInputTests
{
    [Fact]
    public async Task A_Cancellation_Is_Told_By_The_Token_Whatever_The_Exception_That_Surfaces()
    {
        using var run = new CancellationTokenSource();
        var blob = new Mock<BlobClient>();
        blob.Setup(b => b.OpenReadAsync(It.IsAny<BlobOpenReadOptions>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                run.Cancel();
                throw new IOException("closed");
            });
        var input = new AzureBlobReaderInput(blob.Object, "az://c/k", text => text ?? "");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => input.OpenReadAsync(run.Token));
    }

    [Fact]
    public async Task A_Failing_Open_Is_Redacted_And_Carries_No_Inner_Exception()
    {
        var blob = new Mock<BlobClient>();
        blob.Setup(b => b.OpenReadAsync(It.IsAny<BlobOpenReadOptions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new IOException("denied for SECRET"));
        var input = new AzureBlobReaderInput(blob.Object, "az://c/k", text => (text ?? "").Replace("SECRET", "***"));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => input.OpenReadAsync());

        Assert.Equal("Failed to read 'az://c/k': denied for ***", ex.Message);
        Assert.Null(ex.InnerException);
    }
}
