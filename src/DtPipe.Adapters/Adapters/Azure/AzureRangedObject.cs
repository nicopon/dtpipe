using System;
using System.Threading;
using System.Threading.Tasks;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// One blob served by byte range. Its head names the version by ETag, which every range request sends as
/// <c>If-Match</c> and checks on the response. A fault of the service comes out as the SDK raised it, for the caller
/// to redact.
/// </summary>
internal sealed class AzureRangedObject(BlobClient blob) : IRangedObject
{
    public async Task<ObjectHead> HeadAsync(CancellationToken ct)
    {
        var properties = (await blob.GetPropertiesAsync(cancellationToken: ct).ConfigureAwait(false)).Value;
        if (properties.ETag == default)
        {
            throw new InvalidOperationException(
                "the store returned no ETag, so a change of the blob while it is read could not be detected.");
        }
        return new ObjectHead(properties.ContentLength, properties.ETag.ToString());
    }

    public async Task ReadRangeAsync(ObjectHead head, long offset, Memory<byte> destination, CancellationToken ct)
    {
        var options = new BlobDownloadOptions { Range = new HttpRange(offset, destination.Length) };
        if (head.Version is not null) options.Conditions = new BlobRequestConditions { IfMatch = new ETag(head.Version) };

        BlobDownloadStreamingResult result;
        try
        {
            result = (await blob.DownloadStreamingAsync(options, ct).ConfigureAwait(false)).Value;
        }
        // The version is gone, replaced, or now shorter than the range.
        catch (RequestFailedException ex) when (ex.Status is 412 or 404 or 416)
        {
            throw new ObjectChangedException();
        }

        using (result)
        {
            if (head.Version is not null && result.Details.ETag != new ETag(head.Version))
            {
                throw new ObjectChangedException();
            }

            // Checked before the body is read: a store that ignores the range answers with the whole blob.
            if (result.Details.ContentLength != destination.Length)
            {
                throw new InvalidOperationException(
                    $"the store did not honour the byte range of {destination.Length} bytes at {offset}: " +
                    $"{result.Details.ContentLength} bytes.");
            }

            // The body of a response does not always observe the token; closing the response does.
            using var abort = ct.Register(static state => ((IDisposable)state!).Dispose(), result);
            try
            {
                await result.Content.ReadExactlyAsync(destination, ct).ConfigureAwait(false);
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
        }
    }
}
