using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using Apache.Arrow;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.Parquet;
using DtPipe.Adapters.S3;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Integration;

public class S3ReaderIntegrationTests
{
    private static readonly S3ReaderOptions Options = new()
    {
        Endpoint = LocalS3.Endpoint,
        AccessKey = LocalS3.AccessKey,
        SecretKey = LocalS3.SecretKey,
    };

    private static IStreamReader Reader(string key, OptionsRegistry? registry = null)
        => new S3ReaderDescriptor().Create(
            $"s3://{LocalS3.Bucket}/{key}", Options, registry ?? new OptionsRegistry(), LocalS3.Services());

    private static Task PutAsync(AmazonS3Client client, string key, byte[] content)
        => client.PutObjectAsync(new PutObjectRequest
        {
            BucketName = LocalS3.Bucket,
            Key = key,
            InputStream = new MemoryStream(content),
            UseChunkEncoding = false,
        });

    private static async Task<byte[]> ParquetAsync(int startId, int count)
    {
        PipeColumnInfo[] columns = [new("Id", typeof(int), false)];
        var path = Path.Combine(Path.GetTempPath(), $"dtpipe-s3-{Guid.NewGuid():N}.parquet");
        try
        {
            // Plain integers, which compress no further: the file has to outgrow a window.
            await using (var writer = new ParquetDataWriter(path, ParquetPageProfile.V1Plain))
            {
                await writer.InitializeAsync(columns);
                // One row group per 100,000 rows, so a large file is read by seeking between them.
                for (var offset = 0; offset < count; offset += 100_000)
                {
                    var ids = new Int32Array.Builder();
                    var length = Math.Min(100_000, count - offset);
                    for (var i = 0; i < length; i++) ids.Append(startId + offset + i);
                    await writer.WriteRecordBatchAsync(
                        new RecordBatch(ArrowSchemaFactory.Create(columns), [ids.Build()], length));
                }
                await writer.CompleteAsync();
            }
            return await File.ReadAllBytesAsync(path);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static async Task<List<int>> IdsAsync(IStreamReader reader)
    {
        var ids = new List<int>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
            {
                for (var i = 0; i < batch.Length; i++) ids.Add(((Int32Array)batch.Column(0)).GetValue(i)!.Value);
            }
        }
        return ids;
    }

    private static async Task<List<object?[]>> RowsAsync(IStreamReader reader)
    {
        var rows = new List<object?[]>();
        await foreach (var batch in reader.ReadAsRowsAsync(1000))
        {
            rows.AddRange(batch.ToArray());
        }
        return rows;
    }

    [Fact]
    public async Task A_Parquet_Object_Larger_Than_A_Window_Reads_Back_Identically()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var key = $"integ/read-{Guid.NewGuid():N}.parquet";
        var content = await ParquetAsync(0, 3_000_000);
        Assert.True(content.Length > 8 * 1024 * 1024, $"only {content.Length} bytes");
        await PutAsync(client, key, content);

        try
        {
            await using var reader = (IStreamReader)Reader(key);
            await reader.OpenAsync();

            Assert.Equal(Enumerable.Range(0, 3_000_000), await IdsAsync(reader));
        }
        finally
        {
            await LocalS3.DeleteAsync(client, key);
        }
    }

    [Fact]
    public async Task A_Csv_Object_Larger_Than_A_Window_Reads_Every_Row_With_Inferred_Types()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var key = $"integ/read-{Guid.NewGuid():N}.csv";
        var text = new StringBuilder("Id,Name\n");
        for (var i = 0; i < 500_000; i++) text.Append(i).Append(",row-").Append(i).Append(new string('x', 12)).Append('\n');
        var content = Encoding.UTF8.GetBytes(text.ToString());
        Assert.True(content.Length > 8 * 1024 * 1024, $"only {content.Length} bytes");
        await PutAsync(client, key, content);
        var registry = new OptionsRegistry();
        registry.Register(new CsvReaderOptions { AutoColumnTypes = true });

        try
        {
            await using var reader = Reader(key, registry);
            await reader.OpenAsync();
            var rows = await RowsAsync(reader);

            Assert.NotEqual(typeof(string), reader.Columns![0].ClrType);
            Assert.Equal(500_000, rows.Count);
            Assert.Equal("499999", rows[^1][0]!.ToString());
            Assert.Equal("row-499999xxxxxxxxxxxx", rows[^1][1]);
        }
        finally
        {
            await LocalS3.DeleteAsync(client, key);
        }
    }

    [Fact]
    public async Task A_Glob_Concatenates_The_Objects_In_Key_Order_And_Refuses_An_Empty_Match()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var folder = $"integ/glob-{Guid.NewGuid():N}";
        await PutAsync(client, $"{folder}/part-02.parquet", await ParquetAsync(200, 3));
        await PutAsync(client, $"{folder}/part-01.parquet", await ParquetAsync(100, 3));
        await PutAsync(client, $"{folder}/ignored.txt", [1]);

        try
        {
            await using (var reader = (IStreamReader)Reader($"{folder}/part-*.parquet"))
            {
                await reader.OpenAsync();
                Assert.Equal([100, 101, 102, 200, 201, 202], await IdsAsync(reader));
            }

            await using var none = Reader($"{folder}/absent-*.parquet");
            var ex = await Assert.ThrowsAsync<FileNotFoundException>(() => none.OpenAsync());
            Assert.Equal($"No object matches 's3://{LocalS3.Bucket}/{folder}/absent-*.parquet'.", ex.Message);
        }
        finally
        {
            foreach (var name in new[] { "part-01.parquet", "part-02.parquet", "ignored.txt" })
                await LocalS3.DeleteAsync(client, $"{folder}/{name}");
        }
    }

    [Fact]
    public async Task An_Object_Replaced_While_It_Is_Read_Fails_The_Run()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var key = $"integ/changed-{Guid.NewGuid():N}.parquet";
        // Larger than a window: part of it is still to be fetched once the reader has opened.
        var content = await ParquetAsync(0, 3_000_000);
        Assert.True(content.Length > 8 * 1024 * 1024, $"only {content.Length} bytes");
        await PutAsync(client, key, content);

        try
        {
            await using var reader = (IStreamReader)Reader(key);
            await reader.OpenAsync();
            await PutAsync(client, key, await ParquetAsync(5_000_000, 3_000_000));

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => IdsAsync(reader));

            Assert.Contains("changed while it was being read", ex.Message);
        }
        finally
        {
            await LocalS3.DeleteAsync(client, key);
        }
    }

    [Fact]
    public async Task A_Missing_Object_And_An_Empty_One_Fail_Like_Local_Files()
    {
        await LocalS3.EnsureAsync();
        using var client = LocalS3.Client();
        var key = $"integ/empty-{Guid.NewGuid():N}.csv";
        await PutAsync(client, key, []);

        try
        {
            await using var empty = Reader(key);
            var noHeader = await Assert.ThrowsAsync<InvalidOperationException>(() => empty.OpenAsync());
            Assert.Contains("no header line", noHeader.Message);

            await using var missing = Reader($"integ/missing-{Guid.NewGuid():N}.csv");
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => missing.OpenAsync());
            Assert.Contains("does not exist", ex.Message);
        }
        finally
        {
            await LocalS3.DeleteAsync(client, key);
        }
    }
}
