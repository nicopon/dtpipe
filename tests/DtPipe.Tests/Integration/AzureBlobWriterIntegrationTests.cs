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
using DtPipe.Adapters.Csv;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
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

        // Every test writes into one container: create it here so no test depends on the infrastructure's
        // init or on running after another test that creates it.
        await new BlobServiceClient(DockerHelper.LocalAzuriteConnectionString)
            .GetBlobContainerClient(ContainerName)
            .CreateIfNotExistsAsync();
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
            var writer = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, new OptionsRegistry(), sp);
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

            var reader = (IColumnarStreamReader)new AzureReaderDescriptor().Create(uri, readerOptions, new OptionsRegistry(), sp);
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
            var initialWriter = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, new OptionsRegistry(), sp);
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
            var failingWriter = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, new OptionsRegistry(), sp);
            await using (failingWriter)
            {
                await failingWriter.InitializeAsync(columns);
                await failingWriter.WriteRecordBatchAsync(BuildSampleBatch(200, 5));
            }

            var afterFailureBytes = (await blobClient.DownloadContentAsync()).Value.Content.ToArray();
            Assert.Equal(initialBytes, afterFailureBytes);

            // 2. Cancelled CompleteAsync: must throw OperationCanceledException and leave existing blob intact.
            var cancelledWriter = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, new OptionsRegistry(), sp);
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

    [Theory]
    [InlineData(".csv", false)]
    [InlineData(".tsv", false)]
    [InlineData(".jsonl", true)]
    public async Task Write_And_Read_Text_Formats_Via_Az_Preserve_Rows_And_Tsv_Delimiter(string extension, bool columnar)
    {
        await EnsureAzuriteAsync();

        var blobKey = $"integ/roundtrip-{Guid.NewGuid():N}{extension}";
        var uri = $"az://{ContainerName}/{blobKey}";
        var sp = BuildServiceProvider();

        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(string), false),
            new("Name", typeof(string), false)
        };
        var rows = new List<object?[]>
        {
            new object?[] { "1", "alpha" },
            new object?[] { "2", "beta" }
        };

        var writerOptions = new AzureWriterOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var readerOptions = new AzureReaderOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var container = new BlobServiceClient(DockerHelper.LocalAzuriteConnectionString)
            .GetBlobContainerClient(ContainerName);

        try
        {
            var writer = new AzureWriterDescriptor().Create(uri, writerOptions, new OptionsRegistry(), sp);
            await using (writer)
            {
                if (writer is IColumnarDataWriter colWriter)
                {
                    await colWriter.InitializeAsync(columns);
                    var idBuilder = new StringArray.Builder();
                    var nameBuilder = new StringArray.Builder();
                    foreach (var r in rows)
                    {
                        idBuilder.Append((string)r[0]!);
                        nameBuilder.Append((string)r[1]!);
                    }
                    using var batch = new RecordBatch(ArrowSchemaFactory.Create(columns), [idBuilder.Build(), nameBuilder.Build()], rows.Count);
                    await colWriter.WriteRecordBatchAsync(batch);
                    await colWriter.CompleteAsync();
                }
                else
                {
                    var rowWriter = (IRowDataWriter)writer;
                    await rowWriter.InitializeAsync(columns);
                    await rowWriter.WriteBatchAsync(rows);
                    await rowWriter.CompleteAsync();
                }
            }

            if (extension == ".tsv")
            {
                var raw = (await container.GetBlobClient(blobKey).DownloadContentAsync()).Value.Content.ToString();
                Assert.Contains("Id\tName", raw);
                Assert.Contains("1\talpha", raw);
            }

            var reader = new AzureReaderDescriptor().Create(uri, readerOptions, new OptionsRegistry(), sp);
            await using (reader)
            {
                await reader.OpenAsync();
                var readRows = new List<(string Id, string Name)>();
                if (columnar)
                {
                    var colReader = (IColumnarStreamReader)reader;
                    await foreach (var batch in colReader.ReadRecordBatchesAsync())
                    {
                        using (batch)
                        {
                            for (int i = 0; i < batch.Length; i++)
                            {
                                readRows.Add((((StringArray)batch.Column(0)).GetString(i)!, ((StringArray)batch.Column(1)).GetString(i)!));
                            }
                        }
                    }
                }
                else
                {
                    await foreach (var batch in reader.ReadBatchesAsync(100))
                    {
                        for (int i = 0; i < batch.Length; i++)
                        {
                            var r = batch.Span[i];
                            readRows.Add((r[0]!.ToString()!, r[1]!.ToString()!));
                        }
                    }
                }

                Assert.Equal([("1", "alpha"), ("2", "beta")], readRows);
            }
        }
        finally
        {
            await container.DeleteBlobIfExistsAsync(blobKey);
        }
    }

    [Fact]
    public async Task Read_Glob_Via_Az_Concatenates_Blobs_In_Order_And_Rejects_Empty_Match()
    {
        await EnsureAzuriteAsync();

        var folder = $"integ/glob-{Guid.NewGuid():N}";
        var key1 = $"{folder}/part-01.parquet";
        var key2 = $"{folder}/part-02.parquet";
        var globUri = $"az://{ContainerName}/{folder}/part-*.parquet";
        var sp = BuildServiceProvider();

        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), false)
        };

        var writerOptions = new AzureWriterOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var readerOptions = new AzureReaderOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var container = new BlobServiceClient(DockerHelper.LocalAzuriteConnectionString)
            .GetBlobContainerClient(ContainerName);

        try
        {
            foreach (var (key, startId) in new[] { (key2, 3), (key1, 1) })
            {
                var writer = (IColumnarDataWriter)new AzureWriterDescriptor().Create($"az://{ContainerName}/{key}", writerOptions, new OptionsRegistry(), sp);
                await using (writer)
                {
                    await writer.InitializeAsync(columns);
                    await writer.WriteRecordBatchAsync(BuildSampleBatch(startId, 2));
                    await writer.CompleteAsync();
                }
            }

            var reader = (IColumnarStreamReader)new AzureReaderDescriptor().Create(globUri, readerOptions, new OptionsRegistry(), sp);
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

                // Ordinal key order: part-01 then part-02.
                Assert.Equal([(1, "row-1"), (2, "row-2"), (3, "row-3"), (4, "row-4")], readRows);
            }

            var emptyReader = new AzureReaderDescriptor().Create($"az://{ContainerName}/{folder}/missing-*.parquet", readerOptions, new OptionsRegistry(), sp);
            await using (emptyReader)
            {
                await Assert.ThrowsAsync<FileNotFoundException>(() => emptyReader.OpenAsync());
            }
        }
        finally
        {
            await container.DeleteBlobIfExistsAsync(key1);
            await container.DeleteBlobIfExistsAsync(key2);
        }
    }

    [Fact]
    public async Task Write_And_Read_Csv_Via_Az_With_Composed_Separator_Option()
    {
        await EnsureAzuriteAsync();

        var blobKey = $"integ/composed-{Guid.NewGuid():N}.csv";
        var uri = $"az://{ContainerName}/{blobKey}";
        var sp = BuildServiceProvider();

        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(string), false),
            new("Name", typeof(string), false)
        };
        var rows = new List<object?[]>
        {
            new object?[] { "1", "alpha" },
            new object?[] { "2", "beta" }
        };

        var writerOptions = new AzureWriterOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var readerOptions = new AzureReaderOptions { ConnectionString = DockerHelper.LocalAzuriteConnectionString };
        var registry = new OptionsRegistry();
        registry.Register(new CsvWriterOptions { Separator = ";" });
        registry.Register(new CsvReaderOptions { Separator = ";" });

        var container = new BlobServiceClient(DockerHelper.LocalAzuriteConnectionString)
            .GetBlobContainerClient(ContainerName);

        try
        {
            var writer = (IColumnarDataWriter)new AzureWriterDescriptor().Create(uri, writerOptions, registry, sp);
            await using (writer)
            {
                await writer.InitializeAsync(columns);
                await writer.WriteRecordBatchAsync(ArrowRowConverter.ToRecordBatch(ArrowSchemaFactory.Create(columns), rows, rows.Count));
                await writer.CompleteAsync();
            }

            var raw = (await container.GetBlobClient(blobKey).DownloadContentAsync()).Value.Content.ToString();
            Assert.Contains("Id;Name", raw);
            Assert.Contains("1;alpha", raw);

            var reader = new AzureReaderDescriptor().Create(uri, readerOptions, registry, sp);
            await using (reader)
            {
                await reader.OpenAsync();
                var readRows = new List<(string Id, string Name)>();
                await foreach (var batch in reader.ReadBatchesAsync(100))
                {
                    for (int i = 0; i < batch.Length; i++)
                    {
                        var r = batch.Span[i];
                        readRows.Add((r[0]!.ToString()!, r[1]!.ToString()!));
                    }
                }

                Assert.Equal([("1", "alpha"), ("2", "beta")], readRows);
            }
        }
        finally
        {
            await container.DeleteBlobIfExistsAsync(blobKey);
        }
    }
}
