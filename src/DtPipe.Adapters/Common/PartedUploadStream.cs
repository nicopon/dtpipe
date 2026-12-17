using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>
/// A write-only stream over an object store's staged upload. Bytes fill one part-sized buffer, a full part
/// is staged only once more bytes follow, and nothing is published until <see cref="CommitAsync"/> runs.
/// <see cref="Flush"/> and disposal never publish, so a failed or cancelled run leaves the existing object
/// as it was.
/// </summary>
/// <remarks>
/// A stage or a commit that fails, and <see cref="AbandonAsync"/>, end the upload for good: later writes go
/// nowhere, so an encoder torn down afterwards raises no second error, and a later commit throws.
/// </remarks>
internal abstract class PartedUploadStream : Stream
{
    internal const int DefaultPartSize = 8 * 1024 * 1024;

    private readonly Func<string?, string> _redact;
    private readonly byte[] _buffer;

    private InvalidOperationException? _fault;
    private int _buffered;
    private int _stagedParts;
    private long _position;
    private bool _committed;
    private bool _abandoned;
    private bool _disposed;

    protected PartedUploadStream(string displayTarget, Func<string?, string> redact, int partSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partSize);
        DisplayTarget = displayTarget;
        _redact = redact;
        _buffer = new byte[partSize];
    }

    protected string DisplayTarget { get; }

    protected string Redact(string? text) => _redact(text);

    protected int PartSize => _buffer.Length;

    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => !_disposed;

    public override long Length => throw new NotSupportedException("An object upload stream does not support Length.");

    public override long Position
    {
        get => _position;
        set => throw new NotSupportedException("An object upload stream does not support setting Position.");
    }

    /// <summary>Stages one full part, numbered from 1.</summary>
    protected abstract ValueTask StagePartAsync(ArraySegment<byte> part, int partNumber, CancellationToken ct);

    /// <summary>
    /// The form a synchronous write takes, for a store whose SDK has a synchronous call. The default blocks
    /// on <see cref="StagePartAsync"/>, which the SDK's own request timeout bounds.
    /// </summary>
    protected virtual void StagePart(ArraySegment<byte> part, int partNumber)
        => StagePartAsync(part, partNumber, CancellationToken.None).AsTask().GetAwaiter().GetResult();

    /// <summary>
    /// Publishes the object: the <paramref name="stagedParts"/> parts already staged, then
    /// <paramref name="tail"/>, which is empty only for an empty object.
    /// </summary>
    protected abstract ValueTask CommitUploadAsync(ArraySegment<byte> tail, int stagedParts, CancellationToken ct);

    /// <summary>
    /// Releases what the store holds for an upload that will not be committed. Runs once, and must not throw.
    /// </summary>
    protected virtual ValueTask AbandonUploadAsync() => ValueTask.CompletedTask;

    public async ValueTask CommitAsync(CancellationToken ct = default)
    {
        if (_committed) return;
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_abandoned)
        {
            throw _fault ?? new InvalidOperationException(
                $"'{DisplayTarget}' cannot be committed: its upload was abandoned.");
        }
        try
        {
            ct.ThrowIfCancellationRequested();
            await CommitUploadAsync(new ArraySegment<byte>(_buffer, 0, _buffered), _stagedParts, ct).ConfigureAwait(false);
            _committed = true;
        }
        catch (Exception ex)
        {
            await AbandonAsync().ConfigureAwait(false);
            if (ct.IsCancellationRequested) throw new OperationCanceledException(ct);
            throw Fault(ex);
        }
    }

    /// <summary>Ends an upload that will not be committed. No effect once committed.</summary>
    public async ValueTask AbandonAsync()
    {
        if (_committed || _abandoned) return;
        _abandoned = true;
        _buffered = 0;
        await AbandonUploadAsync().ConfigureAwait(false);
    }

    public override void Flush()
    {
        // Format encoders flush as they go (the Parquet encoder per row group): nothing is staged or committed here.
    }

    public override Task FlushAsync(CancellationToken cancellationToken)
        => cancellationToken.IsCancellationRequested ? Task.FromCanceled(cancellationToken) : Task.CompletedTask;

    public override int Read(byte[] buffer, int offset, int count)
        => throw new NotSupportedException("An object upload stream is write-only.");

    public override long Seek(long offset, SeekOrigin origin)
        => throw new NotSupportedException("An object upload stream does not support Seek.");

    public override void SetLength(long value)
        => throw new NotSupportedException("An object upload stream does not support SetLength.");

    public override void WriteByte(byte value)
        => Write(new ReadOnlySpan<byte>(in value));

    public override void Write(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        Write(buffer.AsSpan(offset, count));
    }

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        while (!buffer.IsEmpty && !_abandoned)
        {
            if (_buffered == _buffer.Length) StageBuffer();
            var copied = Fill(buffer);
            buffer = buffer[copied..];
        }
        _position += buffer.Length;
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        while (!buffer.IsEmpty && !_abandoned)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_buffered == _buffer.Length) await StageBufferAsync(cancellationToken).ConfigureAwait(false);
            var copied = Fill(buffer.Span);
            buffer = buffer[copied..];
        }
        _position += buffer.Length;
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && !_disposed)
        {
            AbandonAsync().AsTask().GetAwaiter().GetResult();
        }
        _disposed = true;
        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        await AbandonAsync().ConfigureAwait(false);
        _disposed = true;
    }

    private int Fill(ReadOnlySpan<byte> bytes)
    {
        var count = Math.Min(bytes.Length, _buffer.Length - _buffered);
        bytes[..count].CopyTo(_buffer.AsSpan(_buffered));
        _buffered += count;
        _position += count;
        return count;
    }

    private void StageBuffer()
    {
        try
        {
            StagePart(new ArraySegment<byte>(_buffer, 0, _buffered), _stagedParts + 1);
        }
        catch (Exception ex)
        {
            AbandonAsync().AsTask().GetAwaiter().GetResult();
            throw Fault(ex);
        }
        _stagedParts++;
        _buffered = 0;
    }

    private async ValueTask StageBufferAsync(CancellationToken ct)
    {
        try
        {
            await StagePartAsync(new ArraySegment<byte>(_buffer, 0, _buffered), _stagedParts + 1, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            await AbandonAsync().ConfigureAwait(false);
            if (ct.IsCancellationRequested) throw new OperationCanceledException(ct);
            throw Fault(ex);
        }
        _stagedParts++;
        _buffered = 0;
    }

    private InvalidOperationException Fault(Exception cause)
        => _fault = ObjectStorageFault.Write(DisplayTarget, _redact, cause);
}
