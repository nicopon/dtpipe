using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// <see cref="ReaderInput"/> backed by an Azure Blob via <c>BlobClient.OpenReadAsync</c>.
/// The returned stream is seekable (range requests on demand, no local temp download) and wraps
/// SDK exceptions with credential redaction. A reader that asks for several ranges at once gets them through an
/// <see cref="AzureRangedObject"/> instead, whose head is read once.
/// </summary>
internal sealed class AzureBlobReaderInput : ReaderInput
{
    private readonly BlobClient _blobClient;
    private readonly string _displayTarget;
    private readonly Func<string?, string> _redact;
    private readonly RangedReaderInput _ranges;

    public AzureBlobReaderInput(
        BlobClient blobClient,
        string displayTarget,
        Func<string?, string> redact)
    {
        _blobClient = blobClient;
        _displayTarget = displayTarget;
        _redact = redact;
        _ranges = new RangedReaderInput(new AzureRangedObject(blobClient), displayTarget, redact);
    }

    public override bool IsLocal => false;

    public override bool IsStdio => false;

    public override bool CanReopen => true;

    public override string DisplayName => _displayTarget;

    public override async Task<Stream> OpenReadAsync(CancellationToken ct = default)
    {
        try
        {
            var stream = await _blobClient.OpenReadAsync(
                new BlobOpenReadOptions(allowModifications: false),
                ct).ConfigureAwait(false);
            return new RedactingReadStream(stream, _displayTarget, _redact);
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            throw new OperationCanceledException(ct);
        }
        catch (Exception ex)
        {
            throw ObjectStorageFault.Read(_displayTarget, _redact, ex);
        }
    }

    public override Task<PinnedObject?> OpenRangesAsync(CancellationToken ct = default) => _ranges.OpenRangesAsync(ct);

    private sealed class RedactingReadStream(
        Stream inner,
        string displayTarget,
        Func<string?, string> redact) : Stream
    {
        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => inner.CanSeek;
        public override bool CanWrite => false;

        public override long Length
        {
            get
            {
                try { return inner.Length; }
                catch (Exception ex) when (ex is not OperationCanceledException) { throw Wrap(ex); }
            }
        }

        public override long Position
        {
            get
            {
                try { return inner.Position; }
                catch (Exception ex) when (ex is not OperationCanceledException) { throw Wrap(ex); }
            }
            set
            {
                try { inner.Position = value; }
                catch (Exception ex) when (ex is not OperationCanceledException) { throw Wrap(ex); }
            }
        }

        public override void Flush() => inner.Flush();

        public override int Read(byte[] buffer, int offset, int count)
        {
            try { return inner.Read(buffer, offset, count); }
            catch (Exception ex) when (ex is not OperationCanceledException) { throw Wrap(ex); }
        }

        public override int Read(Span<byte> buffer)
        {
            try { return inner.Read(buffer); }
            catch (Exception ex) when (ex is not OperationCanceledException) { throw Wrap(ex); }
        }

        public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            try { return await inner.ReadAsync(buffer, offset, count, cancellationToken).ConfigureAwait(false); }
            catch (Exception) when (cancellationToken.IsCancellationRequested) { throw new OperationCanceledException(cancellationToken); }
            catch (Exception ex) { throw Wrap(ex); }
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            try { return await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false); }
            catch (Exception) when (cancellationToken.IsCancellationRequested) { throw new OperationCanceledException(cancellationToken); }
            catch (Exception ex) { throw Wrap(ex); }
        }

        public override long Seek(long offset, SeekOrigin origin)
        {
            try { return inner.Seek(offset, origin); }
            catch (Exception ex) when (ex is not OperationCanceledException) { throw Wrap(ex); }
        }

        public override void SetLength(long value)
            => throw new NotSupportedException("Azure Blob read stream is read-only.");

        public override void Write(byte[] buffer, int offset, int count)
            => throw new NotSupportedException("Azure Blob read stream is read-only.");

        protected override void Dispose(bool disposing)
        {
            if (disposing) inner.Dispose();
            base.Dispose(disposing);
        }

        public override ValueTask DisposeAsync() => inner.DisposeAsync();

        private InvalidOperationException Wrap(Exception ex)
            => ObjectStorageFault.Read(displayTarget, redact, ex);
    }
}
