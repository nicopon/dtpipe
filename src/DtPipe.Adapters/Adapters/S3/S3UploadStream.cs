using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using DtPipe.Adapters.Common;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.S3;

/// <summary>
/// The <see cref="PartedUploadStream"/> of an S3 object. An object of at most one part is a single
/// <c>PutObject</c>; a longer one is a multipart upload, started with its first full part and completed with
/// every part's ETag in order. An abandoned upload is aborted, since S3 keeps and bills the parts of an upload
/// nothing ended.
/// </summary>
/// <remarks>
/// Every part but the last has the same size, which Cloudflare R2 requires, so the 10,000 parts an upload may
/// hold bound the size of an object.
/// </remarks>
internal sealed class S3UploadStream : PartedUploadStream
{
    internal const int MaxParts = 10_000;
    internal static readonly TimeSpan AbortTimeout = TimeSpan.FromSeconds(30);

    private readonly IAmazonS3 _client;
    private readonly string _bucket;
    private readonly string _key;
    private readonly ILogger? _logger;
    private readonly List<PartETag> _parts = new();
    private string? _uploadId;

    public S3UploadStream(
        IAmazonS3 client,
        string bucket,
        string key,
        string displayTarget,
        Func<string?, string> redact,
        ILogger? logger = null,
        int partSize = DefaultPartSize)
        : base(displayTarget, redact, partSize)
    {
        _client = client;
        _bucket = bucket;
        _key = key;
        _logger = logger;
    }

    protected override async ValueTask StagePartAsync(ArraySegment<byte> part, int partNumber, CancellationToken ct)
    {
        if (partNumber > MaxParts)
        {
            throw new InvalidOperationException(string.Create(CultureInfo.InvariantCulture,
                $"The object outgrows the {MaxParts:N0} parts of {PartSize / (1024.0 * 1024):0.##} MiB a multipart upload holds ({(long)MaxParts * PartSize / (1024.0 * 1024 * 1024):0.#} GiB). Write less into one object, for example by splitting the output."));
        }

        if (_uploadId is null)
        {
            var started = await _client.InitiateMultipartUploadAsync(
                new InitiateMultipartUploadRequest { BucketName = _bucket, Key = _key }, ct).ConfigureAwait(false);
            _uploadId = started.UploadId;
        }

        using var payload = Payload(part);
        var uploaded = await _client.UploadPartAsync(
            new UploadPartRequest
            {
                BucketName = _bucket,
                Key = _key,
                UploadId = _uploadId,
                PartNumber = partNumber,
                PartSize = part.Count,
                InputStream = payload,
                UseChunkEncoding = false,
            },
            ct).ConfigureAwait(false);
        _parts.Add(new PartETag(partNumber, uploaded.ETag));
    }

    protected override async ValueTask CommitUploadAsync(ArraySegment<byte> tail, int stagedParts, CancellationToken ct)
    {
        if (stagedParts == 0)
        {
            using var payload = Payload(tail);
            await _client.PutObjectAsync(
                new PutObjectRequest { BucketName = _bucket, Key = _key, InputStream = payload, UseChunkEncoding = false },
                ct).ConfigureAwait(false);
            return;
        }

        if (tail.Count > 0)
        {
            await StagePartAsync(tail, stagedParts + 1, ct).ConfigureAwait(false);
        }

        ct.ThrowIfCancellationRequested();
        await _client.CompleteMultipartUploadAsync(
            new CompleteMultipartUploadRequest
            {
                BucketName = _bucket,
                Key = _key,
                UploadId = _uploadId,
                PartETags = new List<PartETag>(_parts),
            },
            ct).ConfigureAwait(false);
    }

    protected override async ValueTask AbandonUploadAsync()
    {
        if (_uploadId is null) return;

        // A token of its own: the run's is already cancelled when a cancelled run abandons its upload.
        using var timeout = new CancellationTokenSource(AbortTimeout);
        try
        {
            await _client.AbortMultipartUploadAsync(
                new AbortMultipartUploadRequest { BucketName = _bucket, Key = _key, UploadId = _uploadId },
                timeout.Token).ConfigureAwait(false);
        }
        catch (AmazonS3Exception ex) when (ex.ErrorCode == "NoSuchUpload")
        {
            // Nothing is left to remove.
        }
        catch (Exception ex)
        {
            // The message alone, redacted: a logger handed the exception writes its whole text.
            _logger?.LogWarning(
                "Could not abort the multipart upload of '{Target}' (upload id {UploadId}): {Error} An incomplete upload is billed until it is removed.",
                DisplayTarget, _uploadId, Redact(ex.Message));
        }
    }

    private static MemoryStream Payload(ArraySegment<byte> part)
        => new(part.Array!, part.Offset, part.Count, writable: false);
}
