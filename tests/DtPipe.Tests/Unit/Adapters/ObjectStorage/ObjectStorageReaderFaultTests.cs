using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

/// <summary>What a format reader does with a fault of the object store under it.</summary>
public class ObjectStorageReaderFaultTests
{
    private static readonly byte[] Csv = Encoding.UTF8.GetBytes("a,b\n1,x\n2,y\n");

    // Serves the object for its first reads, then fails them.
    private sealed class FailingAfter(int goodReads, Exception fault) : IRangedObject
    {
        private int _reads;

        public Task<ObjectHead> HeadAsync(CancellationToken ct) => Task.FromResult(new ObjectHead(Csv.Length, "v1"));

        public Task ReadRangeAsync(ObjectHead head, long offset, Memory<byte> destination, CancellationToken ct)
        {
            if (++_reads > goodReads) throw fault;
            Csv.AsSpan((int)offset, destination.Length).CopyTo(destination.Span);
            return Task.CompletedTask;
        }
    }

    private static CsvStreamReader Reader(IRangedObject source)
        => new(new RangedReaderInput(source, "s3://b/k.csv", text => text ?? ""), new CsvReaderOptions { AutoColumnTypes = true });

    [Theory]
    [InlineData(typeof(ObjectChangedException))]
    [InlineData(typeof(UnauthorizedAccessException))]
    public async Task A_Fault_Of_The_Store_During_Type_Inference_Fails_The_Run_Instead_Of_Reading_Text(Type fault)
    {
        // The first read serves the header; the second, opened by the inference, fails.
        var source = new FailingAfter(1, (Exception)Activator.CreateInstance(fault)!);
        await using var reader = Reader(source);

        await Assert.ThrowsAsync<InvalidOperationException>(() => reader.OpenAsync());
    }

    // A local input whose second open, the inference's, fails.
    private sealed class LocalInputFailingOnReopen : ReaderInput
    {
        private int _opens;

        public override bool IsLocal => true;
        public override bool IsStdio => false;
        public override bool CanReopen => true;
        public override string DisplayName => "local.csv";

        public override Task<Stream> OpenReadAsync(CancellationToken ct = default)
            => ++_opens == 1 ? Task.FromResult<Stream>(new MemoryStream(Csv)) : throw new IOException("unreadable");
    }

    [Fact]
    public async Task A_Local_Input_Still_Falls_Back_To_Text_When_Inference_Fails()
    {
        await using var reader = new CsvStreamReader(
            new LocalInputFailingOnReopen(), new CsvReaderOptions { AutoColumnTypes = true });

        await reader.OpenAsync();

        Assert.Equal([typeof(string), typeof(string)], reader.Columns!.Select(c => c.ClrType));
    }

    [Fact]
    public async Task A_Cancellation_Is_Told_By_The_Token_Whatever_The_Exception_That_Surfaces()
    {
        using var run = new CancellationTokenSource();
        var source = new HeadFailing(() =>
        {
            run.Cancel();
            return new IOException("closed");
        });
        var input = new RangedReaderInput(source, "s3://b/k.csv", text => text ?? "");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => input.OpenReadAsync(run.Token));
    }

    private sealed class HeadFailing(Func<Exception> fault) : IRangedObject
    {
        public Task<ObjectHead> HeadAsync(CancellationToken ct) => throw fault();

        public Task ReadRangeAsync(ObjectHead head, long offset, Memory<byte> destination, CancellationToken ct)
            => throw new NotSupportedException();
    }
}
