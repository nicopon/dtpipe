using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.S3;

/// <summary>Lists the objects of a bucket that a glob location matches.</summary>
internal static class S3Keys
{
    /// <summary>The keys <paramref name="uri"/> matches, in ordinal order. Throws when nothing matches.</summary>
    public static Task<IReadOnlyList<string>> ListAsync(
        IAmazonS3 client, S3ObjectUri uri, Func<string?, string> redact, CancellationToken ct)
        => ObjectKeyListing.MatchAsync(
            (prefix, token) => EnumerateAsync(client, uri.Bucket, prefix, token),
            uri.Key, uri.DisplayUri, "object", redact, ct);

    private static async IAsyncEnumerable<string> EnumerateAsync(
        IAmazonS3 client, string bucket, string? prefix, [EnumeratorCancellation] CancellationToken ct)
    {
        string? continuation = null;
        do
        {
            var page = await client.ListObjectsV2Async(
                new ListObjectsV2Request { BucketName = bucket, Prefix = prefix, ContinuationToken = continuation },
                ct).ConfigureAwait(false);

            // The SDK leaves an empty collection, and a flag the store did not send, null.
            foreach (var item in page.S3Objects ?? [])
            {
                yield return item.Key;
            }

            if (page.IsTruncated != true) yield break;
            continuation = page.NextContinuationToken
                ?? throw new InvalidOperationException("the store truncated the listing without a continuation token.");
        }
        while (true);
    }
}
