using System.Buffers;
using EngineeredWood.IO;

namespace DeltaLake;

/// <summary>
/// A seekable stream a store opened, read by range. Reads are taken one at a time, the stream having one position.
/// </summary>
internal sealed class StreamRandomAccessFile(Stream stream) : IRandomAccessFile
{
    private readonly SemaphoreSlim _turn = new(1, 1);

    public ValueTask<long> GetLengthAsync(CancellationToken cancellationToken = default) => new(stream.Length);

    public async ValueTask<IMemoryOwner<byte>> ReadAsync(FileRange range, CancellationToken cancellationToken = default)
    {
        var buffer = PooledBufferAllocator.Default.Allocate(checked((int)range.Length));
        try
        {
            await _turn.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                stream.Position = range.Offset;
                await stream.ReadExactlyAsync(buffer.Memory[..(int)range.Length], cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _turn.Release();
            }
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
            foreach (var range in ranges)
                buffers.Add(await ReadAsync(range, cancellationToken).ConfigureAwait(false));
            return buffers;
        }
        catch
        {
            foreach (var buffer in buffers) buffer.Dispose();
            throw;
        }
    }

    public void Dispose() => _turn.Dispose();
    public ValueTask DisposeAsync()
    {
        Dispose();
        return default;
    }
}

/// <summary>
/// The stream a store's output opened, written in order. Completing it only flushes: the file is published by
/// <see cref="DeltaStoreOutput.CommitAsync"/> alone, and the stream is the caller's to dispose.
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
