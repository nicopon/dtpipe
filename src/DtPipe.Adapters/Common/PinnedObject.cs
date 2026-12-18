using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The version of an <see cref="IRangedObject"/> its <see cref="ObjectHead"/> names, fetched by range: what a
/// <see cref="RangeReadStream"/> reads through, and what a format reader that asks for several ranges at once is
/// handed. It holds no position, so fetches may run concurrently.
/// </summary>
/// <remarks>
/// A fetch that fails on the transport, or outlasts the attempt timeout, is tried again from the same offset. A fetch
/// must arrive within that timeout, so a caller keeps each one to <see cref="RangeReadStream.DefaultWindowSize"/>: a
/// link slower than about 80 KB/s then fails the read. A change of the object fails it without another attempt. A
/// fetch is cancelled by the token of its read or by the one the object was opened under, so a caller that passes
/// none still stops with the run.
/// </remarks>
internal sealed class PinnedObject
{
    internal const int Attempts = 3;
    internal static readonly TimeSpan DefaultAttemptTimeout = TimeSpan.FromSeconds(100);

    private readonly IRangedObject _source;
    private readonly ObjectHead _head;
    private readonly Func<string?, string> _redact;
    private readonly CancellationToken _openToken;
    private readonly TimeSpan _attemptTimeout;

    public PinnedObject(
        IRangedObject source,
        ObjectHead head,
        string displayTarget,
        Func<string?, string> redact,
        CancellationToken openToken = default,
        TimeSpan? attemptTimeout = null)
    {
        _source = source;
        _head = head;
        DisplayTarget = displayTarget;
        _redact = redact;
        _openToken = openToken;
        _attemptTimeout = attemptTimeout ?? DefaultAttemptTimeout;
    }

    public long Length => _head.Length;

    /// <summary>The object as a message prints it: it never carries a credential.</summary>
    public string DisplayTarget { get; }

    /// <summary>
    /// Fills <paramref name="destination"/> with the bytes from <paramref name="offset"/>, which the caller keeps
    /// inside the object. A fault is redacted and carries no inner exception; a cancellation is one only when a token
    /// asked for it.
    /// </summary>
    public async ValueTask ReadAsync(long offset, Memory<byte> destination, CancellationToken ct)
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
                throw new InvalidOperationException($"'{DisplayTarget}' changed while it was being read. Run again.");
            }
            catch (Exception ex) when (attempt < Attempts && IsTransient(ex))
            {
                using var pause = CancellationTokenSource.CreateLinkedTokenSource(_openToken, ct);
                await Task.Delay(TimeSpan.FromMilliseconds(200 * attempt), pause.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (attemptSource.IsCancellationRequested)
            {
                throw ObjectStorageFault.Read(DisplayTarget, _redact,
                    new TimeoutException($"no complete response within {_attemptTimeout.TotalSeconds:0.###} s on the last of {Attempts} attempts."));
            }
            catch (Exception ex)
            {
                throw ObjectStorageFault.Read(DisplayTarget, _redact, ex);
            }
        }
    }

    // Caller cancellations are caught first, so a cancellation seen here is an attempt's or the SDK's timeout.
    private static bool IsTransient(Exception ex)
        => ex is IOException or HttpRequestException or OperationCanceledException;
}
