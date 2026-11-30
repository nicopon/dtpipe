using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Types;
using Azure.Storage.Blobs;
using DtPipe.Adapters.Azure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DtPipe.Tests.Integration;

public class AzureBlobWriterIntegrationTests
{
    private const string ContainerName = "dtpipe-azure-bucket";

    private static async Task EnsureAzuriteAsync()
    {
        if (!DockerHelper.ShouldReuseInfrastructure() || !await DockerHelper.IsAzuriteReachableAsync())
        {
            Assert.Skip("Azurite integration tests require DTPIPE_TEST_REUSE_INFRA=true with Azurite reachable on 127.0.0.1:10000.");
        }
    }

    private static IServiceProvider BuildServiceProvider()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        return services.BuildServiceProvider();
    }

    private static RecordBatch BuildSampleBatch(int startId, int count)
    {
        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), false)
        };
        var schema = ArrowSchemaFactory.Create(columns);

        var idBuilder = new Int32Array.Builder();
        var nameBuilder = new StringArray.Builder();
        for (int i = 0; i < count; i++)
        {
            var id = startId + i;
            idBuilder.Append(id);
            nameBuilder.Append($"row-{id}");
        }

        return new RecordBatch(schema, [idBuilder.Build(), nameBuilder.Build()], count);
    }

    [Fact]
    public async Task Write_Parquet_Via_Az_Reads_Back_Identically_Without_Local_Side_Effects()
    {
        await EnsureAzuriteAsync();

        var blobKey = $"integ/write-read-{Guid.NewGuid():N}.parquet";
        var uri = $"az://{ContainerName}/{blobKey}";
        var sp = BuildServiceProvider();

        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), false)
        };

        var writerOptions = new AzureWriterOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var readerOptions = new AzureReaderOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };

        var cwdBefore = Directory.GetFileSystemEntries(Directory.GetCurrentDirectory())
            .OrderBy(p => p, StringComparer.Ordinal)
            .ToArray();

        try
        {
            var writer = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, sp);
            await using (writer)
            {
                await writer.InitializeAsync(columns);
                await writer.WriteRecordBatchAsync(BuildSampleBatch(1, 3));
                await writer.CompleteAsync();
            }

            var cwdAfter = Directory.GetFileSystemEntries(Directory.GetCurrentDirectory())
                .OrderBy(p => p, StringComparer.Ordinal)
                .ToArray();
            Assert.Equal(cwdBefore, cwdAfter);

            var reader = (IColumnarStreamReader)new AzureReaderDescriptor().Create(uri, readerOptions, sp);
            await using (reader)
            {
                await reader.OpenAsync();
                var readRows = new List<(int Id, string Name)>();
                await foreach (var batch in reader.ReadRecordBatchesAsync())
                {
                    using (batch)
                    {
                        var ids = (Int32Array)batch.Column(0);
                        var names = (StringArray)batch.Column(1);
                        for (int i = 0; i < batch.Length; i++)
                        {
                            readRows.Add((ids.GetValue(i)!.Value, names.GetString(i)!));
                        }
                    }
                }

                Assert.Equal([(1, "row-1"), (2, "row-2"), (3, "row-3")], readRows);
            }
        }
        finally
        {
            var container = new BlobServiceClient(DockerHelper.LocalAzuriteConnectionString)
                .GetBlobContainerClient(ContainerName);
            await container.DeleteBlobIfExistsAsync(blobKey);
        }
    }

    [Fact]
    public async Task Failed_Or_Cancelled_Run_Leaves_Existing_Blob_And_Working_Directory_Untouched()
    {
        await EnsureAzuriteAsync();

        var blobKey = $"integ/atomic-{Guid.NewGuid():N}.parquet";
        var uri = $"az://{ContainerName}/{blobKey}";
        var sp = BuildServiceProvider();

        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), false)
        };

        var writerOptions = new AzureWriterOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var container = new BlobServiceClient(DockerHelper.LocalAzuriteConnectionString)
            .GetBlobContainerClient(ContainerName);
        await container.CreateIfNotExistsAsync();
        var blobClient = container.GetBlobClient(blobKey);

        try
        {
            // Seed initial valid Parquet blob.
            var initialWriter = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, sp);
            await using (initialWriter)
            {
                await initialWriter.InitializeAsync(columns);
                await initialWriter.WriteRecordBatchAsync(BuildSampleBatch(100, 2));
                await initialWriter.CompleteAsync();
            }

            var initialBytes = (await blobClient.DownloadContentAsync()).Value.Content.ToArray();

            var cwdBefore = Directory.GetFileSystemEntries(Directory.GetCurrentDirectory())
                .OrderBy(p => p, StringComparer.Ordinal)
                .ToArray();

            // 1. Mid-stream failure: write a batch and dispose without CompleteAsync.
            var failingWriter = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, sp);
            await using (failingWriter)
            {
                await failingWriter.InitializeAsync(columns);
                await failingWriter.WriteRecordBatchAsync(BuildSampleBatch(200, 5));
            }

            var afterFailureBytes = (await blobClient.DownloadContentAsync()).Value.Content.ToArray();
            Assert.Equal(initialBytes, afterFailureBytes);

            // 2. Cancelled CompleteAsync: must throw OperationCanceledException and leave existing blob intact.
            var cancelledWriter = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, sp);
            await using (cancelledWriter)
            {
                await cancelledWriter.InitializeAsync(columns);
                await cancelledWriter.WriteRecordBatchAsync(BuildSampleBatch(300, 4));
                using var cts = new CancellationTokenSource();
                await cts.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => cancelledWriter.CompleteAsync(cts.Token).AsTask());
            }

            var afterCancelBytes = (await blobClient.DownloadContentAsync()).Value.Content.ToArray();
            Assert.Equal(initialBytes, afterCancelBytes);

            var cwdAfter = Directory.GetFileSystemEntries(Directory.GetCurrentDirectory())
                .OrderBy(p => p, StringComparer.Ordinal)
                .ToArray();
            Assert.Equal(cwdBefore, cwdAfter);
        }
        finally
        {
            await blobClient.DeleteIfExistsAsync();
        }
    }
}
