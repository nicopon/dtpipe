using System.Buffers;
using EngineeredWood.IO;
using Microsoft.Win32.SafeHandles;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// A <see cref="Stream"/> a <c>ReaderInput</c> opened, read by range. A local file is read through its handle, so
/// the lock the stream took stays the exclusion between a run's source and its target; any other stream has one
/// position, so its reads go one after the other.
/// </summary>
internal sealed class StreamRandomAccessFile(Stream stream) : IRandomAccessFile
{
    private readonly SafeFileHandle? _handle = (stream as FileStream)?.SafeFileHandle;
    private readonly SemaphoreSlim _gate = new(1, 1);

    public ValueTask<long> GetLengthAsync(CancellationToken cancellationToken = default) => new(stream.Length);

    public async ValueTask<IMemoryOwner<byte>> ReadAsync(FileRange range, CancellationToken cancellationToken = default)
    {
        var buffer = PooledBufferAllocator.Default.Allocate(checked((int)range.Length));
        try
        {
            if (_handle is not null) ReadExactly(buffer.Memory.Span, range.Offset);
            else await ReadStreamAsync(buffer.Memory, range.Offset, cancellationToken).ConfigureAwait(false);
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
            var read = RandomAccess.Read(_handle!, buffer, offset);
            if (read == 0) throw new EndOfStreamException("The Parquet file ends before the bytes its footer names.");
            buffer = buffer[read..];
            offset += read;
        }
    }

    private async ValueTask ReadStreamAsync(Memory<byte> buffer, long offset, CancellationToken ct)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            stream.Seek(offset, SeekOrigin.Begin);
            await stream.ReadExactlyAsync(buffer, ct).ConfigureAwait(false);
        }
        finally { _gate.Release(); }
    }

    public void Dispose() => _gate.Dispose();
    public ValueTask DisposeAsync() { _gate.Dispose(); return default; }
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
