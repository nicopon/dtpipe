using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>
/// A seekable, read-only stream over an <see cref="IRangedObject"/>. Bytes are fetched by range, one window
/// at a time, and no response stays open between two reads, so a reader slowed by its target leaves no idle
/// connection behind. Every fetch asks for the version its <see cref="ObjectHead"/> names. A read returns
/// everything asked of it, up to the end of the object.
/// </summary>
/// <remarks>
/// A fetch that fails on the transport, or outlasts the attempt timeout, is tried again from the same offset.
/// A window must arrive within that timeout, so a link slower than about 80 KB/s fails the read. A fetch is
/// cancelled by the token of its read or by the one the stream was opened under, so a caller that passes none
/// still stops with the run.
/// </remarks>
internal sealed class RangeReadStream : Stream
{
    internal const int DefaultWindowSize = 8 * 1024 * 1024;
    internal const int Attempts = 3;
    internal static readonly TimeSpan DefaultAttemptTimeout = TimeSpan.FromSeconds(100);

    private readonly IRangedObject _source;
    private readonly ObjectHead _head;
    private readonly string _displayTarget;
    private readonly Func<string?, string> _redact;
    private readonly CancellationToken _openToken;
    private readonly int _windowSize;
    private readonly TimeSpan _attemptTimeout;

    private byte[]? _window;
    private long _windowStart;
    private int _windowLength;
    private long _position;
    private bool _disposed;

    public RangeReadStream(
        IRangedObject source,
        ObjectHead head,
        string displayTarget,
        Func<string?, string> redact,
        CancellationToken openToken = default,
        int windowSize = DefaultWindowSize,
        TimeSpan? attemptTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(windowSize);
        _source = source;
        _head = head;
        _displayTarget = displayTarget;
        _redact = redact;
        _openToken = openToken;
        _windowSize = windowSize;
        _attemptTimeout = attemptTimeout ?? DefaultAttemptTimeout;
    }

    public override bool CanRead => !_disposed;
    public override bool CanSeek => !_disposed;
    public override bool CanWrite => false;

    public override long Length
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _head.Length;
        }
    }

    public override long Position
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _position;
        }
        set
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            _position = value;
        }
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var target = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => _position + offset,
            SeekOrigin.End => _head.Length + offset,
            _ => throw new ArgumentOutOfRangeException(nameof(origin)),
        };
        if (target < 0) throw new IOException("Cannot seek before the beginning of the object.");
        return _position = target;
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        return Read(buffer.AsSpan(offset, count));
    }

    public override int Read(Span<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var total = 0;
        while (total < buffer.Length && _position < _head.Length)
        {
            if (!TryCopyFromWindow(buffer[total..], out var copied))
            {
                FillWindowAsync(CancellationToken.None).AsTask().GetAwaiter().GetResult();
                continue;
            }
            total += copied;
        }
        return total;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var total = 0;
        while (total < buffer.Length && _position < _head.Length)
        {
            if (TryCopyFromWindow(buffer.Span[total..], out var copied))
            {
                total += copied;
                continue;
            }

            // A request of a window or more goes straight into the caller's buffer, one window at a time.
            if (Math.Min(buffer.Length - total, _head.Length - _position) >= _windowSize)
            {
                await FetchAsync(_position, buffer.Slice(total, _windowSize), cancellationToken).ConfigureAwait(false);
                _position += _windowSize;
                total += _windowSize;
                continue;
            }

            await FillWindowAsync(cancellationToken).ConfigureAwait(false);
        }
        return total;
    }

    public override void Flush() { }

    public override void SetLength(long value)
        => throw new NotSupportedException("An object read stream is read-only.");

    public override void Write(byte[] buffer, int offset, int count)
        => throw new NotSupportedException("An object read stream is read-only.");

    protected override void Dispose(bool disposing)
    {
        _disposed = true;
        _window = null;
        base.Dispose(disposing);
    }

    private bool TryCopyFromWindow(Span<byte> destination, out int copied)
    {
        copied = 0;
        if (_window is null || _position < _windowStart || _position >= _windowStart + _windowLength) return false;

        var start = (int)(_position - _windowStart);
        copied = Math.Min(destination.Length, _windowLength - start);
        _window.AsSpan(start, copied).CopyTo(destination);
        _position += copied;
        return true;
    }

    private async ValueTask FillWindowAsync(CancellationToken ct)
    {
        var length = (int)Math.Min(_windowSize, _head.Length - _position);
        _window ??= new byte[(int)Math.Min(_windowSize, _head.Length)];
        // Nothing of the old window stays readable while it is overwritten.
        _windowLength = 0;
        await FetchAsync(_position, _window.AsMemory(0, length), ct).ConfigureAwait(false);
        _windowStart = _position;
        _windowLength = length;
    }

    private async ValueTask FetchAsync(long offset, Memory<byte> destination, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            _openToken.ThrowIfCancellationRequested();
            ct.ThrowIfCancellationRequested();

            using var attemptSource = CancellationTokenSource.CreateLinkedTokenSource(_openToken, ct);
            attemptSource.CancelAfter(_attemptTimeout);
            try
            {
                await _source.ReadRangeAsync(_head, offset, destination, attemptSource.Token).ConfigureAwait(false);
                return;
            }
            catch (Exception) when (_openToken.IsCancellationRequested || ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct.IsCancellationRequested ? ct : _openToken);
            }
            catch (ObjectChangedException)
            {
                throw new InvalidOperationException($"'{_displayTarget}' changed while it was being read. Run again.");
            }
            catch (Exception ex) when (attempt < Attempts && IsTransient(ex))
            {
                using var pause = CancellationTokenSource.CreateLinkedTokenSource(_openToken, ct);
                await Task.Delay(TimeSpan.FromMilliseconds(200 * attempt), pause.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (attemptSource.IsCancellationRequested)
            {
                throw ObjectStorageFault.Read(_displayTarget, _redact,
                    new TimeoutException($"no complete response within {_attemptTimeout.TotalSeconds:0.###} s on the last of {Attempts} attempts."));
            }
            catch (Exception ex)
            {
                throw ObjectStorageFault.Read(_displayTarget, _redact, ex);
            }
        }
    }

    // Caller cancellations are caught first, so a cancellation seen here is an attempt's or the SDK's timeout.
    private static bool IsTransient(Exception ex)
        => ex is IOException or HttpRequestException or OperationCanceledException;
}
