using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Adapters.Common;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class PartedUploadStreamTests
{
    private sealed class RecordingUpload(int partSize = 8)
        : PartedUploadStream("s3://b/k", text => (text ?? "").Replace("SECRET", "***"), partSize)
    {
        public List<(int Number, byte[] Bytes)> Staged { get; } = new();
        public (int StagedParts, byte[] Tail)? Committed { get; private set; }
        public int Abandons { get; private set; }
        public Func<Exception?>? StageFault { get; set; }
        public Exception? CommitFault { get; set; }

        protected override ValueTask StagePartAsync(ArraySegment<byte> part, int partNumber, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (StageFault?.Invoke() is { } fault) throw fault;
            Staged.Add((partNumber, part.ToArray()));
            return ValueTask.CompletedTask;
        }

        protected override ValueTask CommitUploadAsync(ArraySegment<byte> tail, int stagedParts, CancellationToken ct)
        {
            if (CommitFault is not null) throw CommitFault;
            Committed = (stagedParts, tail.ToArray());
            return ValueTask.CompletedTask;
        }

        protected override ValueTask AbandonUploadAsync()
        {
            Abandons++;
            return ValueTask.CompletedTask;
        }
    }

    private static byte[] Bytes(int count) => Enumerable.Range(0, count).Select(i => (byte)i).ToArray();

    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    [InlineData(8)]
    public async Task An_Object_Of_At_Most_One_Part_Commits_Without_Staging(int length)
    {
        var upload = new RecordingUpload();
        await upload.WriteAsync(Bytes(length));

        await upload.CommitAsync();

        Assert.Empty(upload.Staged);
        Assert.Equal(0, upload.Committed!.Value.StagedParts);
        Assert.Equal(Bytes(length), upload.Committed.Value.Tail);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Longer_Object_Stages_Full_Parts_In_Order_And_Commits_The_Tail(bool synchronous)
    {
        var upload = new RecordingUpload();
        var content = Bytes(20);
        if (synchronous)
        {
            upload.Write(content, 0, 3);
            upload.WriteByte(content[3]);
            upload.Write(content.AsSpan(4));
        }
        else
        {
            await upload.WriteAsync(content.AsMemory(0, 4));
            await upload.WriteAsync(content.AsMemory(4));
        }

        await upload.CommitAsync();

        Assert.Equal([1, 2], upload.Staged.Select(p => p.Number));
        Assert.Equal(content[..16], upload.Staged.SelectMany(p => p.Bytes));
        Assert.Equal(2, upload.Committed!.Value.StagedParts);
        Assert.Equal(content[16..], upload.Committed.Value.Tail);
        Assert.Equal(20, upload.Position);
    }

    [Fact]
    public async Task Flush_And_Dispose_After_A_Commit_Send_Nothing_More()
    {
        var upload = new RecordingUpload();
        upload.Write(Bytes(5));
        upload.Flush();
        await upload.FlushAsync();
        Assert.Empty(upload.Staged);
        Assert.Null(upload.Committed);

        await upload.CommitAsync();
        await upload.DisposeAsync();
        await upload.CommitAsync();

        Assert.Equal(0, upload.Abandons);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disposal_Without_A_Commit_Abandons_Once_And_Publishes_Nothing(bool synchronous)
    {
        var upload = new RecordingUpload();
        upload.Write(Bytes(8));

        if (synchronous)
        {
            upload.Dispose();
            upload.Dispose();
        }
        else
        {
            await upload.DisposeAsync();
            await upload.DisposeAsync();
        }

        Assert.Equal(1, upload.Abandons);
        Assert.Empty(upload.Staged);
        Assert.Null(upload.Committed);
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await upload.CommitAsync());
    }

    [Fact]
    public async Task Writes_After_An_Abandon_Go_Nowhere()
    {
        var upload = new RecordingUpload();
        upload.Write(Bytes(8));
        await upload.AbandonAsync();

        upload.Write(Bytes(40));
        await upload.WriteAsync(Bytes(40));

        Assert.Empty(upload.Staged);
        Assert.Equal(1, upload.Abandons);
        Assert.Equal(88, upload.Position);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.CommitAsync());
        Assert.Contains("abandoned", ex.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Failed_Stage_Abandons_And_Is_Reported_Redacted(bool synchronous)
    {
        var upload = new RecordingUpload { StageFault = () => new IOException("refused SECRET") };

        var ex = synchronous
            ? Assert.Throws<InvalidOperationException>(() => upload.Write(Bytes(9)))
            : await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.WriteAsync(Bytes(9)));

        Assert.Equal("Failed to write 's3://b/k': refused ***", ex.Message);
        Assert.Null(ex.InnerException);
        Assert.Equal(1, upload.Abandons);

        // The encoder torn down afterwards raises nothing, and the commit repeats the first fault.
        upload.Write(Bytes(40));
        var again = await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.CommitAsync());
        Assert.Equal(ex.Message, again.Message);
        Assert.Null(upload.Committed);
    }

    [Fact]
    public async Task A_Failed_Commit_Abandons_And_Is_Reported_Redacted()
    {
        var upload = new RecordingUpload { CommitFault = new IOException("refused SECRET") };
        upload.Write(Bytes(3));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.CommitAsync());

        Assert.Equal("Failed to write 's3://b/k': refused ***", ex.Message);
        Assert.Null(ex.InnerException);
        Assert.Equal(1, upload.Abandons);
    }

    [Fact]
    public async Task A_Cancelled_Stage_Abandons_And_Stays_A_Cancellation()
    {
        using var run = new CancellationTokenSource();
        var upload = new RecordingUpload
        {
            StageFault = () =>
            {
                run.Cancel();
                return new OperationCanceledException(run.Token);
            },
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await upload.WriteAsync(Bytes(9), run.Token));

        Assert.Equal(1, upload.Abandons);
    }

    [Fact]
    public async Task A_Cancellation_That_Surfaces_As_Another_Exception_Is_Still_A_Cancellation()
    {
        using var run = new CancellationTokenSource();
        var upload = new RecordingUpload
        {
            StageFault = () =>
            {
                run.Cancel();
                return new IOException("closed");
            },
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await upload.WriteAsync(Bytes(9), run.Token));

        Assert.Equal(1, upload.Abandons);
    }

    [Fact]
    public async Task A_Timeout_Of_The_Store_Is_A_Fault_Not_A_Cancellation()
    {
        var upload = new RecordingUpload { StageFault = () => new TaskCanceledException("timed out") };

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await upload.WriteAsync(Bytes(9)));

        Assert.Equal(1, upload.Abandons);
    }

    [Fact]
    public async Task A_Commit_Already_Cancelled_Publishes_Nothing()
    {
        var upload = new RecordingUpload();
        upload.Write(Bytes(3));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await upload.CommitAsync(new CancellationToken(canceled: true)));

        Assert.Null(upload.Committed);
        Assert.Equal(1, upload.Abandons);
    }
}
