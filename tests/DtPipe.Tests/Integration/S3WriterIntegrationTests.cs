using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Parquet;
using DtPipe.Adapters.S3;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Integration;

public class S3WriterIntegrationTests
{
    private static readonly PipeColumnInfo[] Columns = [new("Id", typeof(int), false), new("Name", typeof(string), false)];

    private static readonly S3WriterOptions Options = new()
    {
        Endpoint = LocalS3.Endpoint,
        AccessKey = LocalS3.AccessKey,
        SecretKey = LocalS3.SecretKey,
    };

    private static IDataWriter Writer(string key)
        => new S3WriterDescriptor().Create($"s3://{LocalS3.Bucket}/{key}", Options, new OptionsRegistry(), LocalS3.Services());

    private static RecordBatch Batch(int startId, int count)
    {
        var ids = new Int32Array.Builder();
        var names = new StringArray.Builder();
        for (var id = startId; id < startId + count; id++)
        {
            ids.Append(id);
            names.Append($"row-{id}");
        }
        return new RecordBatch(ArrowSchemaFactory.Create(Columns), [ids.Build(), names.Build()], count);
    }

    // About 1 KiB per row, so 20,000 rows fill more than two of the writer's 8 MiB parts.
    private static object?[][] WideRows(int count)
        => Enumerable.Range(0, count).Select(i => new object?[] { i, new string((char)('a' + i % 26), 1024) }).ToArray();

    private static async Task<(int Rows, int FirstId)> ReadParquetAsync(byte[] content)
    {
        var path = Path.Combine(Path.GetTempPath(), $"dtpipe-s3-{Guid.NewGuid():N}.parquet");
        await File.WriteAllBytesAsync(path, content);
        try
        {
            await using var reader = new ParquetStreamReader(path);
            await reader.OpenAsync();
            var rows = 0;
            var first = -1;
            await foreach (var batch in reader.ReadRecordBatchesAsync())
            {
                using (batch)
                {
                    if (rows == 0) first = ((Int32Array)batch.Column(0)).GetValue(0)!.Value;
                    rows += batch.Length;
                }
            }
            return (rows, first);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task A_Small_Object_Is_Published_Whole_Without_A_Multipart_Upload()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var key = $"integ/small-{Guid.NewGuid():N}.parquet";

        try
        {
            await using (var writer = (IColumnarDataWriter)Writer(key))
            {
                await writer.InitializeAsync(Columns);
                await writer.WriteRecordBatchAsync(Batch(1, 3));
                await writer.CompleteAsync();
            }

            Assert.Equal((3, 1), await ReadParquetAsync(await LocalS3.DownloadAsync(client, key)));
            var head = await client.GetObjectMetadataAsync(LocalS3.Bucket, key);
            Assert.DoesNotContain("-", head.ETag);
        }
        finally
        {
            await LocalS3.DeleteAsync(client, key);
        }
    }

    [Fact]
    public async Task A_Large_Object_Is_Uploaded_In_Parts_And_Reads_Back_Identically()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var key = $"integ/large-{Guid.NewGuid():N}.csv";
        var rows = WideRows(20_000);

        try
        {
            await using (var writer = (IColumnarDataWriter)Writer(key))
            {
                await writer.InitializeAsync(Columns);
                foreach (var chunk in rows.Chunk(1000)) await writer.WriteRecordBatchAsync(chunk.ToRecordBatch(Columns));
                Assert.Equal(1, await LocalS3.PendingUploadsAsync(client, key));
                await writer.CompleteAsync();
            }

            // A multipart object's ETag ends with its number of parts.
            var head = await client.GetObjectMetadataAsync(LocalS3.Bucket, key);
            Assert.EndsWith("-3\"", head.ETag);
            Assert.Equal(0, await LocalS3.PendingUploadsAsync(client, key));

            var lines = Encoding.UTF8.GetString(await LocalS3.DownloadAsync(client, key))
                .Split('\n', StringSplitOptions.RemoveEmptyEntries);
            Assert.Equal(rows.Select(r => $"{r[0]},{r[1]}").Prepend("Id,Name"), lines.Select(l => l.TrimEnd('\r')));
        }
        finally
        {
            await LocalS3.DeleteAsync(client, key);
        }
    }

    [Fact]
    public async Task A_Failed_Or_Cancelled_Run_Leaves_The_Existing_Object_And_No_Unfinished_Upload()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var key = $"integ/atomic-{Guid.NewGuid():N}.csv";
        var rows = WideRows(10_000);
        var cwdBefore = Directory.GetFileSystemEntries(Directory.GetCurrentDirectory()).Order(StringComparer.Ordinal).ToArray();

        try
        {
            await using (var seed = (IColumnarDataWriter)Writer(key))
            {
                await seed.InitializeAsync(Columns);
                await seed.WriteRecordBatchAsync(new[] { new object?[] { 100, "seed" } }.ToRecordBatch(Columns));
                await seed.CompleteAsync();
            }
            var initial = await LocalS3.DownloadAsync(client, key);

            // A run that fails after a part is uploaded.
            await using (var failing = (IColumnarDataWriter)Writer(key))
            {
                await failing.InitializeAsync(Columns);
                await failing.WriteRecordBatchAsync(rows.ToRecordBatch(Columns));
                Assert.Equal(1, await LocalS3.PendingUploadsAsync(client, key));
            }
            Assert.Equal(0, await LocalS3.PendingUploadsAsync(client, key));
            Assert.Equal(initial, await LocalS3.DownloadAsync(client, key));

            // A run cancelled before its commit.
            await using (var cancelled = (IColumnarDataWriter)Writer(key))
            {
                await cancelled.InitializeAsync(Columns);
                await cancelled.WriteRecordBatchAsync(rows.ToRecordBatch(Columns));
                Assert.Equal(1, await LocalS3.PendingUploadsAsync(client, key));
                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    async () => await cancelled.CompleteAsync(new CancellationToken(canceled: true)));
            }
            Assert.Equal(0, await LocalS3.PendingUploadsAsync(client, key));
            Assert.Equal(initial, await LocalS3.DownloadAsync(client, key));

            Assert.Equal(cwdBefore, Directory.GetFileSystemEntries(Directory.GetCurrentDirectory()).Order(StringComparer.Ordinal).ToArray());
        }
        finally
        {
            await LocalS3.DeleteAsync(client, key);
        }
    }

    [Fact]
    public async Task A_Missing_Bucket_Fails_The_Commit_Naming_The_Target()
    {
        await LocalS3.EnsureAsync();
        var writer = (IColumnarDataWriter)new S3WriterDescriptor().Create(
            "s3://dtpipe-no-such-bucket/out.csv", Options, new OptionsRegistry(), LocalS3.Services());

        await using (writer)
        {
            await writer.InitializeAsync(Columns);
            await writer.WriteRecordBatchAsync(new[] { new object?[] { 1, "a" } }.ToRecordBatch(Columns));

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await writer.CompleteAsync());

            Assert.Contains("s3://dtpipe-no-such-bucket/out.csv", ex.Message);
            Assert.Null(ex.InnerException);
        }
    }
}
