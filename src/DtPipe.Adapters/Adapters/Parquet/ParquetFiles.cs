using System.Buffers;
using DtPipe.Adapters.Common;
using EngineeredWood.IO;
using Microsoft.Win32.SafeHandles;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// The <see cref="FileStream"/> a <c>ReaderInput</c> opened on a local file, read by range through its handle: the lock
/// the stream took stays the exclusion between a run's source and its target, and reads at two offsets share no
/// position.
/// </summary>
internal sealed class StreamRandomAccessFile(FileStream stream) : IRandomAccessFile
{
    private readonly SafeFileHandle _handle = stream.SafeFileHandle;

    public ValueTask<long> GetLengthAsync(CancellationToken cancellationToken = default) => new(stream.Length);

    public ValueTask<IMemoryOwner<byte>> ReadAsync(FileRange range, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var buffer = PooledBufferAllocator.Default.Allocate(checked((int)range.Length));
        try
        {
            ReadExactly(buffer.Memory.Span, range.Offset);
            return new(buffer);
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
    }

    public async ValueTask<IReadOnlyList<IMemoryOwner<byte>>> ReadRangesAsync(IReadOnlyList<FileRange> ranges, CancellationToken cancellationToken = default)
    {
        var buffers = new List<IMemoryOwner<byte>>(ranges.Count);
        try
        {
            foreach (var range in ranges) buffers.Add(await ReadAsync(range, cancellationToken).ConfigureAwait(false));
            return buffers;
        }
        catch
        {
            foreach (var buffer in buffers) buffer.Dispose();
            throw;
        }
    }

    private void ReadExactly(Span<byte> buffer, long offset)
    {
        while (buffer.Length > 0)
        {
            var read = RandomAccess.Read(_handle, buffer, offset);
            if (read == 0) throw new EndOfStreamException("The Parquet file ends before the bytes its footer names.");
            buffer = buffer[read..];
            offset += read;
        }
    }

    public void Dispose() { }
    public ValueTask DisposeAsync() => default;
}

/// <summary>
/// An object of a store, read by range: each range is its own request, cut at the window of <c>RangeReadStream</c> so
/// that one fetch keeps to the attempt timeout, and at most <see cref="MaxRequestsInFlight"/> run at once, whoever
/// asks. The version, the faults and the cancellation are <see cref="PinnedObject"/>'s.
/// </summary>
/// <remarks>
/// It gives no <see cref="IReadConcurrencyHint"/>: with one, the reader fetches a row group's compressed chunks whole
/// before decoding it, whatever their size, and the coalescing reader copies them out of its merged requests, so about
/// twice that is held at once. Without one it reads pages in windows, as from a local file, and the coalescing reader
/// fetches a window's ranges at once.
/// </remarks>
internal sealed class ObjectRandomAccessFile(PinnedObject source, int pieceBytes = RangeReadStream.DefaultWindowSize)
    : IRandomAccessFile
{
    internal const int MaxRequestsInFlight = 8;

    // Never disposed: a fetch a disposal cancels may still release it.
    private readonly SemaphoreSlim _inFlight = new(MaxRequestsInFlight, MaxRequestsInFlight);

    public ValueTask<long> GetLengthAsync(CancellationToken cancellationToken = default) => new(source.Length);

    public async ValueTask<IMemoryOwner<byte>> ReadAsync(FileRange range, CancellationToken cancellationToken = default)
    {
        if (range.Offset < 0 || range.Length < 0 || range.Offset > source.Length - range.Length)
            throw new EndOfStreamException("The Parquet file ends before the bytes its footer names.");

        var buffer = PooledBufferAllocator.Default.Allocate(checked((int)range.Length));
        try
        {
            if (buffer.Memory.Length <= pieceBytes)
            {
                if (buffer.Memory.Length > 0)
                    await FetchAsync(range.Offset, buffer.Memory, cancellationToken).ConfigureAwait(false);
                return buffer;
            }

            var pieces = new List<Task>();
            for (var start = 0; start < buffer.Memory.Length; start += pieceBytes)
            {
                var length = Math.Min(pieceBytes, buffer.Memory.Length - start);
                pieces.Add(FetchAsync(range.Offset + start, buffer.Memory.Slice(start, length), cancellationToken));
            }
            await Task.WhenAll(pieces).ConfigureAwait(false);
            return buffer;
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
    }

    public async ValueTask<IReadOnlyList<IMemoryOwner<byte>>> ReadRangesAsync(IReadOnlyList<FileRange> ranges, CancellationToken cancellationToken = default)
    {
        var reads = new Task<IMemoryOwner<byte>>[ranges.Count];
        for (var i = 0; i < reads.Length; i++) reads[i] = ReadAsync(ranges[i], cancellationToken).AsTask();
        try
        {
            return await Task.WhenAll(reads).ConfigureAwait(false);
        }
        catch
        {
            foreach (var read in reads)
                if (read.IsCompletedSuccessfully) read.Result.Dispose();
            throw;
        }
    }

    private async Task FetchAsync(long offset, Memory<byte> destination, CancellationToken ct)
    {
        await _inFlight.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await source.ReadAsync(offset, destination, ct).ConfigureAwait(false);
        }
        finally
        {
            _inFlight.Release();
        }
    }

    public void Dispose() { }
    public ValueTask DisposeAsync() => default;
}

/// <summary>
/// The stream a <c>WriterOutput</c> opened, written in order. Completing it only flushes: the file is published by
/// <c>WriterOutput.CommitAsync</c> alone, and the stream is the caller's to dispose.
/// </summary>
internal sealed class StreamSequentialFile(Stream stream) : ISequentialFile
{
    public long Position { get; private set; }

    public async ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        await stream.WriteAsync(data, cancellationToken).ConfigureAwait(false);
        Position += data.Length;
    }

    public ValueTask FlushAsync(CancellationToken cancellationToken = default) => default;

    public async ValueTask CompleteAsync(CancellationToken cancellationToken = default)
        => await stream.FlushAsync(cancellationToken).ConfigureAwait(false);

    public void Dispose() { }
    public ValueTask DisposeAsync() => default;
}
