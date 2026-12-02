using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Adapters.Common;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class RangeReadStreamTests
{
    private sealed class FakeObject(byte[] content) : IRangedObject
    {
        public List<(long Offset, int Count)> Ranges { get; } = new();
        public int Heads { get; private set; }
        public Func<int, CancellationToken, Task>? BeforeRange { get; set; }
        public Exception? HeadFault { get; set; }
        public string Version { get; set; } = "v1";

        public Task<ObjectHead> HeadAsync(CancellationToken ct)
        {
            Heads++;
            if (HeadFault is not null) throw HeadFault;
            return Task.FromResult(new ObjectHead(content.Length, Version));
        }

        public async Task ReadRangeAsync(ObjectHead head, long offset, Memory<byte> destination, CancellationToken ct)
        {
            Ranges.Add((offset, destination.Length));
            if (BeforeRange is not null) await BeforeRange(Ranges.Count, ct);
            if (head.Version != Version) throw new ObjectChangedException();
            content.AsSpan((int)offset, destination.Length).CopyTo(destination.Span);
        }
    }

    private static byte[] Content(int length) => Enumerable.Range(0, length).Select(i => (byte)(i % 251)).ToArray();

    private static RangeReadStream Open(
        FakeObject source, int length, int window = 16, CancellationToken openToken = default, TimeSpan? attemptTimeout = null)
        => new(source, new ObjectHead(length, "v1"), "s3://b/k", text => (text ?? "").Replace("SECRET", "***"),
            openToken, window, attemptTimeout);

    private static Task<int> ReadSome(Stream stream) => stream.ReadAsync(new byte[4]).AsTask();

    [Fact]
    public async Task Sequential_Reads_Fetch_One_Window_At_A_Time()
    {
        var content = Content(40);
        var source = new FakeObject(content);
        await using var stream = Open(source, content.Length);

        var read = new MemoryStream();
        var buffer = new byte[5];
        int n;
        while ((n = await stream.ReadAsync(buffer)) > 0) read.Write(buffer, 0, n);

        Assert.Equal(content, read.ToArray());
        Assert.Equal([(0L, 16), (16L, 16), (32L, 8)], source.Ranges);
    }

    [Fact]
    public void Synchronous_Reads_Return_The_Same_Bytes()
    {
        var content = Content(40);
        var source = new FakeObject(content);
        using var stream = Open(source, content.Length);

        var buffer = new byte[100];
        var total = stream.Read(buffer, 0, buffer.Length);

        Assert.Equal(40, total);
        Assert.Equal(content, buffer[..40]);
        Assert.Equal(0, stream.Read(buffer, 0, buffer.Length));
    }

    [Fact]
    public async Task A_Large_Read_Returns_Everything_Asked_One_Window_Per_Request()
    {
        var content = Content(50);
        var source = new FakeObject(content);
        await using var stream = Open(source, content.Length);

        var buffer = new byte[45];
        var total = await stream.ReadAsync(buffer);

        Assert.Equal(45, total);
        Assert.Equal(content[..45], buffer);
        Assert.Equal([(0L, 16), (16L, 16), (32L, 16)], source.Ranges);
    }

    [Fact]
    public async Task Seek_And_Length_Serve_A_Footer_First_Reader()
    {
        var content = Content(100);
        var source = new FakeObject(content);
        await using var stream = Open(source, content.Length);
        Assert.Equal(100, stream.Length);
        Assert.Empty(source.Ranges);

        stream.Seek(-8, SeekOrigin.End);
        var footer = new byte[8];
        await stream.ReadExactlyAsync(footer);
        Assert.Equal(content[92..], footer);
        Assert.Equal((92L, 8), Assert.Single(source.Ranges));

        // A seek inside the window already fetched asks for nothing more.
        stream.Position = 94;
        Assert.Equal(content[94], (byte)stream.ReadByte());
        Assert.Single(source.Ranges);

        stream.Seek(-30, SeekOrigin.Current);
        var earlier = new byte[4];
        await stream.ReadExactlyAsync(earlier);
        Assert.Equal(content[65..69], earlier);
        Assert.Equal((65L, 16), source.Ranges[1]);
    }

    [Fact]
    public async Task Positions_Outside_The_Object_Read_Nothing_Or_Are_Refused()
    {
        var source = new FakeObject(Content(10));
        await using var stream = Open(source, 10);

        stream.Seek(25, SeekOrigin.Begin);
        Assert.Equal(0, await stream.ReadAsync(new byte[4]));
        Assert.Throws<IOException>(() => stream.Seek(-1, SeekOrigin.Begin));
        Assert.Throws<ArgumentOutOfRangeException>(() => stream.Position = -1);
        Assert.Empty(source.Ranges);
    }

    [Fact]
    public async Task An_Empty_Object_Is_Never_Asked_For_A_Range()
    {
        var source = new FakeObject([]);
        await using var stream = Open(source, 0);

        Assert.Equal(0, stream.Length);
        Assert.Equal(0, await stream.ReadAsync(new byte[4]));
        Assert.Equal(0, stream.Read(new byte[4], 0, 4));
        Assert.Empty(source.Ranges);
    }

    [Fact]
    public async Task A_Changed_Object_Fails_The_Read_Without_Another_Attempt()
    {
        var source = new FakeObject(Content(40));
        await using var stream = Open(source, 40);
        await stream.ReadExactlyAsync(new byte[16]);

        source.Version = "v2";
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ReadSome(stream));

        Assert.Contains("'s3://b/k' changed while it was being read", ex.Message);
        Assert.Equal(2, source.Ranges.Count);
    }

    [Fact]
    public async Task A_Transport_Fault_Is_Tried_Again_From_The_Same_Offset()
    {
        var content = Content(40);
        var source = new FakeObject(content)
        {
            BeforeRange = (call, _) => call == 1 ? throw new IOException("reset") : Task.CompletedTask,
        };
        await using var stream = Open(source, content.Length);

        var buffer = new byte[10];
        await stream.ReadExactlyAsync(buffer);

        Assert.Equal(content[..10], buffer);
        Assert.Equal([(0L, 16), (0L, 16)], source.Ranges);
    }

    [Fact]
    public async Task A_Lasting_Fault_Is_Redacted_And_Carries_No_Inner_Exception()
    {
        var source = new FakeObject(Content(40))
        {
            BeforeRange = (_, _) => throw new HttpRequestException("refused for SECRET"),
        };
        await using var stream = Open(source, 40);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ReadSome(stream));

        Assert.Equal("Failed to read 's3://b/k': refused for ***", ex.Message);
        Assert.Null(ex.InnerException);
        Assert.Equal(RangeReadStream.Attempts, source.Ranges.Count);
    }

    [Fact]
    public async Task A_Fault_The_Transport_Cannot_Pass_Is_Not_Tried_Again()
    {
        var source = new FakeObject(Content(40))
        {
            BeforeRange = (_, _) => throw new UnauthorizedAccessException("denied"),
        };
        await using var stream = Open(source, 40);

        await Assert.ThrowsAsync<InvalidOperationException>(() => ReadSome(stream));

        Assert.Single(source.Ranges);
    }

    [Fact]
    public async Task A_Stalled_Fetch_Ends_As_A_Fault_Not_As_A_Cancellation()
    {
        var source = new FakeObject(Content(40))
        {
            BeforeRange = (_, ct) => Task.Delay(Timeout.Infinite, ct),
        };
        await using var stream = Open(source, 40, attemptTimeout: TimeSpan.FromMilliseconds(30));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ReadSome(stream));

        Assert.Contains("no complete response", ex.Message);
        Assert.Contains($"last of {RangeReadStream.Attempts} attempts", ex.Message);
        Assert.Equal(RangeReadStream.Attempts, source.Ranges.Count);
    }

    [Fact]
    public async Task The_Open_Token_Cancels_A_Read_That_Passes_None()
    {
        using var run = new CancellationTokenSource();
        var source = new FakeObject(Content(40))
        {
            BeforeRange = async (_, ct) =>
            {
                run.Cancel();
                await Task.Delay(Timeout.Infinite, ct);
            },
        };
        await using var stream = Open(source, 40, openToken: run.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ReadSome(stream));

        Assert.Single(source.Ranges);
    }

    [Fact]
    public async Task An_Input_Reads_The_Head_Once_Across_Two_Opens()
    {
        var source = new FakeObject(Content(40));
        var input = new RangedReaderInput(source, "s3://b/k", text => text ?? "");

        await using (var first = await input.OpenReadAsync())
        {
            await first.ReadExactlyAsync(new byte[4]);
        }

        source.Version = "v2";
        await using var second = await input.OpenReadAsync();

        Assert.Equal(1, source.Heads);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ReadSome(second));
    }

    [Fact]
    public async Task A_Failing_Head_Is_Redacted_And_Carries_No_Inner_Exception()
    {
        var source = new FakeObject([]) { HeadFault = new HttpRequestException("403 for SECRET") };
        var input = new RangedReaderInput(source, "s3://b/k", text => (text ?? "").Replace("SECRET", "***"));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => input.OpenReadAsync());

        Assert.Equal("Failed to read 's3://b/k': 403 for ***", ex.Message);
        Assert.Null(ex.InnerException);
    }
}
