using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Azure.Storage.Blobs;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Delta;
using DtPipe.Adapters.Parquet;
using DtPipe.Tests.Helpers;
using EngineeredWood.IO;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

/// <summary>A Parquet file of an object store, read by concurrent ranges of the version its head named.</summary>
public sealed class ParquetRangedReadTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-ranged-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private sealed class FakeObject(byte[] content) : IRangedObject
    {
        private int _calls;
        private int _inFlight;
        private int _maxInFlight;

        public ConcurrentQueue<(long Offset, int Count)> Ranges { get; } = new();
        public int Heads { get; private set; }
        public int MaxInFlight => _maxInFlight;
        public string Version { get; set; } = "v1";
        public Func<int, Task>? BeforeRange { get; set; }

        public Task<ObjectHead> HeadAsync(CancellationToken ct)
        {
            Heads++;
            return Task.FromResult(new ObjectHead(content.Length, Version));
        }

        public async Task ReadRangeAsync(ObjectHead head, long offset, Memory<byte> destination, CancellationToken ct)
        {
            var call = Interlocked.Increment(ref _calls);
            Ranges.Enqueue((offset, destination.Length));
            var now = Interlocked.Increment(ref _inFlight);
            int seen;
            while (now > (seen = _maxInFlight) && Interlocked.CompareExchange(ref _maxInFlight, now, seen) != seen) { }
            try
            {
                if (BeforeRange is not null) await BeforeRange(call);
                if (head.Version != Version) throw new ObjectChangedException();
                content.AsSpan((int)offset, destination.Length).CopyTo(destination.Span);
            }
            finally
            {
                Interlocked.Decrement(ref _inFlight);
            }
        }
    }

    private static byte[] Content(int length) => Enumerable.Range(0, length).Select(i => (byte)(i % 251)).ToArray();

    private static string Redact(string? text) => (text ?? "").Replace("SECRET", "***");

    private static ObjectRandomAccessFile File(FakeObject source, int length, int pieceBytes = 16)
        => new(new PinnedObject(source, new ObjectHead(length, "v1"), "s3://b/k", Redact), pieceBytes);

    private byte[] ParquetBytes(int rows)
    {
        var path = Path.Combine(_dir, "source.parquet");
        ParquetFixtures.FromDuck(path, $"SELECT i AS id, 'row ' || i AS t, i % 7 AS n FROM range({rows}) r(i)", "ROW_GROUP_SIZE 2048");
        return System.IO.File.ReadAllBytes(path);
    }

    private static async Task<(long Rows, long IdSum)> ReadAllAsync(ParquetStreamReader reader)
    {
        long rows = 0, sum = 0;
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
            {
                rows += batch.Length;
                var ids = (Int64Array)batch.Column(0);
                for (var i = 0; i < ids.Length; i++) sum += ids.GetValue(i)!.Value;
            }
        }
        return (rows, sum);
    }

    [Fact]
    public async Task A_Remote_File_Is_Read_By_Ranges_Into_The_Rows_A_Local_Read_Gives()
    {
        var bytes = ParquetBytes(10_000);
        var source = new FakeObject(bytes);
        await using var remote = new ParquetStreamReader(new RangedReaderInput(source, "s3://b/k.parquet", Redact));
        await using var local = new ParquetStreamReader(Path.Combine(_dir, "source.parquet"));
        await remote.OpenAsync();
        await local.OpenAsync();

        Assert.Equal(await ReadAllAsync(local), await ReadAllAsync(remote));
        Assert.Equal(1, source.Heads);
        // The column chunks are asked for as ranges: a cursor's window over so small a file runs to its end.
        Assert.Contains(source.Ranges, r => r.Offset + r.Count < bytes.Length - 8);
    }

    [Fact]
    public async Task Ranges_Are_Fetched_At_Once_Up_To_The_Bound()
    {
        var content = Content(400);
        var source = new FakeObject(content) { BeforeRange = _ => Task.Delay(20) };
        await using var file = File(source, content.Length);

        var ranges = Enumerable.Range(0, 20).Select(i => new FileRange(i * 20, 10)).ToArray();
        var buffers = await file.ReadRangesAsync(ranges);

        Assert.Equal(ObjectRandomAccessFile.MaxRequestsInFlight, source.MaxInFlight);
        for (var i = 0; i < ranges.Length; i++)
        {
            Assert.Equal(content.AsSpan(i * 20, 10).ToArray(), buffers[i].Memory.ToArray());
            buffers[i].Dispose();
        }
    }

    [Fact]
    public async Task A_Range_Larger_Than_A_Window_Is_Fetched_In_Window_Pieces()
    {
        var content = Content(64);
        var source = new FakeObject(content);
        await using var file = File(source, content.Length, pieceBytes: 16);

        using var buffer = await file.ReadAsync(new FileRange(5, 40));

        Assert.Equal(content.AsSpan(5, 40).ToArray(), buffer.Memory.ToArray());
        Assert.Equal([(5L, 16), (21L, 16), (37L, 8)], source.Ranges.OrderBy(r => r.Offset));
    }

    [Fact]
    public async Task A_Range_Past_The_End_Is_Refused_Without_A_Request()
    {
        var source = new FakeObject(Content(40));
        await using var file = File(source, 40);

        await Assert.ThrowsAsync<EndOfStreamException>(async () => await file.ReadAsync(new FileRange(30, 20)));

        Assert.Empty(source.Ranges);
    }

    [Fact]
    public async Task A_Transport_Fault_Is_Tried_Again_From_The_Same_Offset()
    {
        var content = Content(40);
        var source = new FakeObject(content)
        {
            BeforeRange = call => call == 1 ? throw new IOException("reset") : Task.CompletedTask,
        };
        await using var file = File(source, content.Length);

        using var buffer = await file.ReadAsync(new FileRange(8, 10));

        Assert.Equal(content.AsSpan(8, 10).ToArray(), buffer.Memory.ToArray());
        Assert.Equal([(8L, 10), (8L, 10)], source.Ranges);
    }

    [Fact]
    public async Task A_Change_Of_The_Object_After_Its_Footer_Fails_The_Read()
    {
        var source = new FakeObject(ParquetBytes(10_000));
        await using var reader = new ParquetStreamReader(new RangedReaderInput(source, "s3://b/k.parquet", Redact));
        await reader.OpenAsync();

        source.Version = "v2";
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ReadAllAsync(reader));

        Assert.Contains("'s3://b/k.parquet' changed while it was being read", ex.Message);
        Assert.Equal(1, source.Heads);
    }

    [Fact]
    public async Task A_Lasting_Fault_Reaches_The_Parquet_Reader_Redacted()
    {
        var source = new FakeObject(ParquetBytes(100))
        {
            BeforeRange = _ => throw new HttpRequestException("refused for SECRET"),
        };
        await using var reader = new ParquetStreamReader(new RangedReaderInput(source, "s3://b/k.parquet", Redact));

        var ex = await Assert.ThrowsAnyAsync<Exception>(() => reader.OpenAsync());

        Assert.Contains("Failed to read 's3://b/k.parquet': refused for ***", ex.Message);
        for (Exception? e = ex; e is not null; e = e.InnerException) Assert.DoesNotContain("SECRET", e.Message);
    }

    [Fact]
    public void A_Delta_File_Of_An_Azure_Table_Reaches_The_Parquet_Reader_With_Its_Ranges()
    {
        var blob = new Mock<BlobClient>();
        var container = new Mock<BlobContainerClient>();
        container.Setup(c => c.GetBlobClient(It.IsAny<string>())).Returns(blob.Object);
        var store = new AzureDeltaStore(container.Object, "table", "az://c/table", text => text ?? "");

        var input = store.OpenRead("part-0.parquet").AsReaderInput();

        Assert.IsType<AzureBlobReaderInput>(input);
        Assert.Equal("az://c/table/part-0.parquet", input.DisplayName);
    }
}
