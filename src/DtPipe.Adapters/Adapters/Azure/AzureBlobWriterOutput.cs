using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Azure.Storage.Blobs.Specialized;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// <see cref="WriterOutput"/> backed by an Azure block blob. Bytes are buffered and staged via Put Block
/// as the buffer fills, and committed atomically via Put Block List only when <see cref="CommitAsync"/>
/// runs at the end of <c>CompleteAsync</c>.
/// </summary>
internal sealed class AzureBlobWriterOutput : WriterOutput
{
    private readonly BlockBlobClient _blobClient;
    private readonly string _displayTarget;
    private readonly Func<string?, string> _redact;
    private readonly int _blockSize;
    private BlockBlobWriteStream? _stream;

    public AzureBlobWriterOutput(
        BlockBlobClient blobClient,
        string displayTarget,
        Func<string?, string> redact,
        int blockSize = BlockBlobWriteStream.DefaultBlockSize)
    {
        _blobClient = blobClient;
        _displayTarget = displayTarget;
        _redact = redact;
        _blockSize = blockSize;
    }

    public override bool IsLocal => false;

    public override string? LocalPath => null;

    public override Stream Open()
    {
        _stream = new BlockBlobWriteStream(_blobClient, _displayTarget, _redact, _blockSize);
        return _stream;
    }

    public override ValueTask CommitAsync(CancellationToken ct = default)
        => _stream is null ? ValueTask.CompletedTask : _stream.CommitAsync(ct);
}

/// <summary>
/// Write-only stream that stages fixed-size blocks via <c>StageBlock</c> /
/// <c>StageBlockAsync</c> and commits the block list only when
/// <see cref="CommitAsync"/> is called. <see cref="Flush"/>, <see cref="FlushAsync"/>, and disposal
/// never commit or contact Azure, so failed or cancelled runs leave the existing blob intact.
/// </summary>
internal sealed class BlockBlobWriteStream : Stream
{
    internal const int DefaultBlockSize = 8 * 1024 * 1024;

    private readonly BlockBlobClient _blobClient;
    private readonly string _displayTarget;
    private readonly Func<string?, string> _redact;
    private readonly byte[] _buffer;
    private readonly string _writeId = Guid.NewGuid().ToString("N");
    private readonly List<string> _blockIds = new();

    private int _buffered;
    private long _position;
    private bool _committed;
    private bool _disposed;

    public BlockBlobWriteStream(
        BlockBlobClient blobClient,
        string displayTarget,
        Func<string?, string> redact,
        int blockSize = DefaultBlockSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        _blobClient = blobClient;
        _displayTarget = displayTarget;
        _redact = redact;
        _buffer = new byte[blockSize];
    }

    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => !_disposed;

    public override long Length => throw new NotSupportedException("BlockBlobWriteStream does not support Length.");

    public override long Position
    {
        get => _position;
        set => throw new NotSupportedException("BlockBlobWriteStream does not support setting Position.");
    }

    public override void Flush()
    {
        // Format encoders (such as Parquet.Net per row group) call Flush; never stage partial blocks or commit here.
    }

    public override Task FlushAsync(CancellationToken cancellationToken)
        => cancellationToken.IsCancellationRequested ? Task.FromCanceled(cancellationToken) : Task.CompletedTask;

    public override int Read(byte[] buffer, int offset, int count)
        => throw new NotSupportedException("BlockBlobWriteStream is write-only.");

    public override long Seek(long offset, SeekOrigin origin)
        => throw new NotSupportedException("BlockBlobWriteStream does not support Seek.");

    public override void SetLength(long value)
        => throw new NotSupportedException("BlockBlobWriteStream does not support SetLength.");

    public override void WriteByte(byte value)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _buffer[_buffered++] = value;
        _position++;
        if (_buffered == _buffer.Length)
        {
            StageBufferedBlockSync();
        }
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        Write(buffer.AsSpan(offset, count));
    }

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        while (!buffer.IsEmpty)
        {
            var toCopy = Math.Min(buffer.Length, _buffer.Length - _buffered);
            buffer[..toCopy].CopyTo(_buffer.AsSpan(_buffered));
            _buffered += toCopy;
            _position += toCopy;
            buffer = buffer[toCopy..];

            if (_buffered == _buffer.Length)
            {
                StageBufferedBlockSync();
            }
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        while (!buffer.IsEmpty)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var toCopy = Math.Min(buffer.Length, _buffer.Length - _buffered);
            buffer.Span[..toCopy].CopyTo(_buffer.AsSpan(_buffered));
            _buffered += toCopy;
            _position += toCopy;
            buffer = buffer[toCopy..];

            if (_buffered == _buffer.Length)
            {
                await StageBufferedBlockAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    public async ValueTask CommitAsync(CancellationToken ct = default)
    {
        if (_committed) return;
        ObjectDisposedException.ThrowIf(_disposed, this);
        ct.ThrowIfCancellationRequested();

        if (_buffered > 0)
        {
            await StageBufferedBlockAsync(ct).ConfigureAwait(false);
        }

        ct.ThrowIfCancellationRequested();

        try
        {
            await _blobClient.CommitBlockListAsync(_blockIds, cancellationToken: ct).ConfigureAwait(false);
            _committed = true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw Wrap(ex);
        }
    }

    protected override void Dispose(bool disposing)
    {
        _disposed = true;
        base.Dispose(disposing);
    }

    public override ValueTask DisposeAsync()
    {
        _disposed = true;
        return ValueTask.CompletedTask;
    }

    private string FormatBlockId(int index)
        => Convert.ToBase64String(Encoding.ASCII.GetBytes($"{_writeId}-{index:D6}"));

    private void StageBufferedBlockSync()
    {
        var blockId = FormatBlockId(_blockIds.Count);
        using var payload = new MemoryStream(_buffer, 0, _buffered, writable: false);
        try
        {
            _blobClient.StageBlock(blockId, payload);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw Wrap(ex);
        }
        _blockIds.Add(blockId);
        _buffered = 0;
    }

    private async ValueTask StageBufferedBlockAsync(CancellationToken ct)
    {
        var blockId = FormatBlockId(_blockIds.Count);
        using var payload = new MemoryStream(_buffer, 0, _buffered, writable: false);
        try
        {
            await _blobClient.StageBlockAsync(blockId, payload, cancellationToken: ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw Wrap(ex);
        }
        _blockIds.Add(blockId);
        _buffered = 0;
    }

    // Do not attach the raw SDK exception as InnerException: ExceptionChainFlattener would emit
    // unredacted SAS query parameters from Azure.RequestFailedException.Message.
    private InvalidOperationException Wrap(Exception ex)
        => new($"Failed to write '{_displayTarget}': {_redact(ex.Message)}");
}
