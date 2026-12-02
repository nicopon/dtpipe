using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using DtPipe.Adapters.S3;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class S3UploadStreamTests
{
    private sealed class FakeStore
    {
        public Mock<IAmazonS3> Client { get; } = new(MockBehavior.Strict);
        public List<string> Calls { get; } = new();
        public List<byte[]> Bodies { get; } = new();
        public CompleteMultipartUploadRequest? Completed { get; private set; }
        public AbortMultipartUploadRequest? Aborted { get; private set; }
        public bool AbortTokenWasLive { get; private set; }
        public Func<int, Exception?>? PartFault { get; set; }
        public Exception? CompleteFault { get; set; }
        public Exception? AbortFault { get; set; }

        public FakeStore()
        {
            Client.Setup(c => c.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
                .Returns((PutObjectRequest r, CancellationToken _) =>
                {
                    Assert.False(r.UseChunkEncoding);
                    Calls.Add($"put {r.BucketName}/{r.Key}");
                    Bodies.Add(Drain(r.InputStream));
                    return Task.FromResult(new PutObjectResponse());
                });
            Client.Setup(c => c.InitiateMultipartUploadAsync(It.IsAny<InitiateMultipartUploadRequest>(), It.IsAny<CancellationToken>()))
                .Returns((InitiateMultipartUploadRequest r, CancellationToken _) =>
                {
                    Calls.Add($"initiate {r.BucketName}/{r.Key}");
                    return Task.FromResult(new InitiateMultipartUploadResponse { UploadId = "upload-1" });
                });
            Client.Setup(c => c.UploadPartAsync(It.IsAny<UploadPartRequest>(), It.IsAny<CancellationToken>()))
                .Returns((UploadPartRequest r, CancellationToken ct) =>
                {
                    ct.ThrowIfCancellationRequested();
                    Assert.False(r.UseChunkEncoding);
                    Assert.Equal("upload-1", r.UploadId);
                    var number = r.PartNumber!.Value;
                    if (PartFault?.Invoke(number) is { } fault) throw fault;
                    Calls.Add($"part {number}");
                    var body = Drain(r.InputStream);
                    Assert.Equal(body.Length, r.PartSize);
                    Bodies.Add(body);
                    return Task.FromResult(new UploadPartResponse { ETag = $"\"etag-{number}\"", PartNumber = number });
                });
            Client.Setup(c => c.CompleteMultipartUploadAsync(It.IsAny<CompleteMultipartUploadRequest>(), It.IsAny<CancellationToken>()))
                .Returns((CompleteMultipartUploadRequest r, CancellationToken _) =>
                {
                    if (CompleteFault is not null) throw CompleteFault;
                    Calls.Add("complete");
                    Completed = r;
                    return Task.FromResult(new CompleteMultipartUploadResponse());
                });
            Client.Setup(c => c.AbortMultipartUploadAsync(It.IsAny<AbortMultipartUploadRequest>(), It.IsAny<CancellationToken>()))
                .Returns((AbortMultipartUploadRequest r, CancellationToken ct) =>
                {
                    Calls.Add("abort");
                    Aborted = r;
                    AbortTokenWasLive = ct.CanBeCanceled && !ct.IsCancellationRequested;
                    if (AbortFault is not null) throw AbortFault;
                    return Task.FromResult(new AbortMultipartUploadResponse());
                });
        }

        public S3UploadStream Open(int partSize = 8, ILogger? logger = null)
            => new(Client.Object, "bucket", "dir/out.csv", "s3://bucket/dir/out.csv",
                text => (text ?? "").Replace("SECRET", "***"), logger, partSize);

        private static byte[] Drain(Stream stream)
        {
            var copy = new MemoryStream();
            stream.CopyTo(copy);
            return copy.ToArray();
        }
    }

    private sealed class RecordingLogger : ILogger
    {
        public List<(LogLevel Level, string Message, Exception? Exception)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Add((logLevel, formatter(state, exception), exception));
    }

    private static byte[] Bytes(int count) => Enumerable.Range(0, count).Select(i => (byte)i).ToArray();

    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    [InlineData(8)]
    public async Task An_Object_Of_At_Most_One_Part_Is_A_Single_Put(int length)
    {
        var store = new FakeStore();
        await using var upload = store.Open();
        await upload.WriteAsync(Bytes(length));

        await upload.CommitAsync();

        Assert.Equal(["put bucket/dir/out.csv"], store.Calls);
        Assert.Equal(Bytes(length), Assert.Single(store.Bodies));
    }

    [Fact]
    public async Task A_Longer_Object_Uploads_Its_Parts_In_Order_Then_Completes_With_Their_ETags()
    {
        var store = new FakeStore();
        await using (var upload = store.Open())
        {
            await upload.WriteAsync(Bytes(20));
            Assert.Equal(["initiate bucket/dir/out.csv", "part 1", "part 2"], store.Calls);
            await upload.CommitAsync();
        }

        Assert.Equal(["initiate bucket/dir/out.csv", "part 1", "part 2", "part 3", "complete"], store.Calls);
        Assert.Equal(Bytes(20), store.Bodies.SelectMany(b => b));
        Assert.Equal([8, 8, 4], store.Bodies.Select(b => b.Length));
        Assert.Equal("upload-1", store.Completed!.UploadId);
        Assert.Equal(
            [(1, "\"etag-1\""), (2, "\"etag-2\""), (3, "\"etag-3\"")],
            store.Completed.PartETags.Select(p => (p.PartNumber!.Value, p.ETag)));
    }

    [Fact]
    public void Synchronous_Writes_Upload_The_Same_Parts()
    {
        var store = new FakeStore();
        using var upload = store.Open();

        upload.Write(Bytes(17), 0, 17);

        Assert.Equal(["initiate bucket/dir/out.csv", "part 1", "part 2"], store.Calls);
        Assert.Equal(Bytes(16), store.Bodies.SelectMany(b => b));
    }

    [Fact]
    public async Task Flush_Sends_Nothing_And_An_Unstaged_Upload_Is_Abandoned_Without_A_Call()
    {
        var store = new FakeStore();
        await using (var upload = store.Open())
        {
            await upload.WriteAsync(Bytes(8));
            upload.Flush();
            await upload.FlushAsync();
        }

        Assert.Empty(store.Calls);
    }

    [Fact]
    public async Task Disposal_Without_A_Commit_Aborts_The_Multipart_Upload()
    {
        var store = new FakeStore();
        await using (var upload = store.Open())
        {
            await upload.WriteAsync(Bytes(20));
        }

        Assert.Equal(["initiate bucket/dir/out.csv", "part 1", "part 2", "abort"], store.Calls);
        Assert.Equal("upload-1", store.Aborted!.UploadId);
        Assert.Equal("dir/out.csv", store.Aborted.Key);
    }

    [Fact]
    public async Task A_Failed_Part_Aborts_And_Is_Reported_Redacted()
    {
        var store = new FakeStore { PartFault = n => n == 2 ? new AmazonS3Exception("denied for SECRET") : null };
        await using var upload = store.Open();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.WriteAsync(Bytes(20)));

        Assert.Equal("Failed to write 's3://bucket/dir/out.csv': denied for ***", ex.Message);
        Assert.Null(ex.InnerException);
        Assert.Equal(["initiate bucket/dir/out.csv", "part 1", "abort"], store.Calls);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.CommitAsync());
        Assert.DoesNotContain("complete", store.Calls);
    }

    [Fact]
    public async Task A_Failed_Completion_Aborts()
    {
        var store = new FakeStore { CompleteFault = new AmazonS3Exception("InvalidPart") };
        await using var upload = store.Open();
        await upload.WriteAsync(Bytes(20));

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.CommitAsync());

        Assert.Equal("abort", store.Calls[^1]);
        Assert.Single(store.Calls, "abort");
    }

    [Fact]
    public async Task A_Cancelled_Run_Aborts_Under_A_Token_Of_Its_Own()
    {
        using var run = new CancellationTokenSource();
        var store = new FakeStore
        {
            PartFault = n =>
            {
                if (n < 2) return null;
                run.Cancel();
                return new OperationCanceledException(run.Token);
            },
        };
        await using var upload = store.Open();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await upload.WriteAsync(Bytes(20), run.Token));

        Assert.Equal("abort", store.Calls[^1]);
        Assert.True(store.AbortTokenWasLive);
    }

    [Fact]
    public async Task A_Failing_Abort_Warns_With_The_Redacted_Message_Alone()
    {
        var store = new FakeStore { AbortFault = new AmazonS3Exception("no abort for SECRET") };
        var logger = new RecordingLogger();
        var upload = store.Open(logger: logger);
        await upload.WriteAsync(Bytes(20));

        await upload.DisposeAsync();

        var entry = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Warning, entry.Level);
        Assert.Null(entry.Exception);
        Assert.Contains("upload-1", entry.Message);
        Assert.Contains("no abort for ***", entry.Message);
        Assert.DoesNotContain("SECRET", entry.Message);
    }

    [Fact]
    public async Task An_Upload_The_Store_No_Longer_Holds_Aborts_In_Silence()
    {
        var store = new FakeStore { AbortFault = new AmazonS3Exception("gone") { ErrorCode = "NoSuchUpload" } };
        var logger = new RecordingLogger();
        var upload = store.Open(logger: logger);
        await upload.WriteAsync(Bytes(20));

        await upload.DisposeAsync();

        Assert.Empty(logger.Entries);
    }

    [Fact]
    public async Task The_Ten_Thousand_And_First_Part_Is_Refused_And_The_Upload_Aborted()
    {
        var store = new FakeStore();
        await using var upload = store.Open(partSize: 1);
        await upload.WriteAsync(Bytes(S3UploadStream.MaxParts + 1));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.CommitAsync());

        Assert.Contains("10,000 parts", ex.Message);
        Assert.Contains("splitting the output", ex.Message);
        Assert.Equal(S3UploadStream.MaxParts, store.Bodies.Count);
        Assert.Equal("abort", store.Calls[^1]);
        Assert.DoesNotContain("complete", store.Calls);
    }
}
