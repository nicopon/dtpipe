using System;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.S3;

/// <summary>
/// One S3 object served by byte range. Its head names the version by ETag, which every range request sends as
/// <c>If-Match</c> and checks on the response.
/// </summary>
internal sealed class S3RangedObject(IAmazonS3 client, string bucket, string key) : IRangedObject
{
    public async Task<ObjectHead> HeadAsync(CancellationToken ct)
    {
        try
        {
            var response = await client.GetObjectMetadataAsync(
                new GetObjectMetadataRequest { BucketName = bucket, Key = key }, ct).ConfigureAwait(false);
            if (string.IsNullOrEmpty(response.ETag))
            {
                throw new InvalidOperationException(
                    "the store returned no ETag, so a change of the object while it is read could not be detected.");
            }
            return new ObjectHead(response.ContentLength, response.ETag);
        }
        // A HEAD response has no body, so the SDK's message says nothing about the cause.
        catch (AmazonS3Exception ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            throw new FileNotFoundException("the object does not exist (HTTP 404).");
        }
        catch (AmazonS3Exception ex)
        {
            throw new InvalidOperationException($"the store answered HTTP {(int)ex.StatusCode} ({ex.StatusCode}): {ex.Message}");
        }
    }

    // The same version may come quoted or weak from one request to the next.
    private static bool SameVersion(string left, string right)
        => string.Equals(Bare(left), Bare(right), StringComparison.Ordinal);

    private static string Bare(string etag) => (etag.StartsWith("W/", StringComparison.Ordinal) ? etag[2..] : etag).Trim('"');

    public async Task ReadRangeAsync(ObjectHead head, long offset, Memory<byte> destination, CancellationToken ct)
    {
        var request = new GetObjectRequest
        {
            BucketName = bucket,
            Key = key,
            ByteRange = new ByteRange(offset, offset + destination.Length - 1),
        };
        if (head.Version is not null) request.EtagToMatch = head.Version;

        GetObjectResponse response;
        try
        {
            response = await client.GetObjectAsync(request, ct).ConfigureAwait(false);
        }
        // The version is gone, replaced, or now shorter than the range.
        catch (AmazonS3Exception ex) when (ex.StatusCode is HttpStatusCode.PreconditionFailed
            or HttpStatusCode.NotFound or HttpStatusCode.RequestedRangeNotSatisfiable)
        {
            throw new ObjectChangedException();
        }

        using (response)
        {
            if (head.Version is not null && response.ETag is not null && !SameVersion(response.ETag, head.Version))
            {
                throw new ObjectChangedException();
            }

            // Checked before the body is read: a store that ignores the range answers with the whole object.
            var wholeObject = offset == 0 && destination.Length == head.Length;
            if (response.ContentLength != destination.Length
                || (response.HttpStatusCode != HttpStatusCode.PartialContent && !wholeObject))
            {
                throw new InvalidOperationException(
                    $"the store did not honour the byte range of {destination.Length} bytes at {offset}: " +
                    $"HTTP {(int)response.HttpStatusCode} with {response.ContentLength} bytes.");
            }

            // The body of a response does not always observe the token; closing the response does.
            using var abort = ct.Register(static state => ((IDisposable)state!).Dispose(), response);
            try
            {
                await response.ResponseStream.ReadExactlyAsync(destination, ct).ConfigureAwait(false);
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
        }
    }
}
