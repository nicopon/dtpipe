using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Azure;

/// <summary>Lists the blobs of a container that a glob location matches.</summary>
internal static class AzureBlobKeys
{
    /// <summary>The keys <paramref name="uri"/> matches, in ordinal order. Throws when nothing matches.</summary>
    public static Task<IReadOnlyList<string>> ListAsync(
        BlobContainerClient container,
        AzureBlobUri uri,
        Func<string?, string> redact,
        CancellationToken ct)
        => ObjectKeyListing.MatchAsync(
            (prefix, token) => EnumerateAsync(container, prefix, token),
            uri.Key, uri.DisplayUri, "blob", redact, ct);

    private static async IAsyncEnumerable<string> EnumerateAsync(
        BlobContainerClient container, string? prefix, [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var item in container.GetBlobsAsync(
            BlobTraits.None,
            BlobStates.None,
            prefix: prefix,
            cancellationToken: ct).ConfigureAwait(false))
        {
            yield return item.Name;
        }
    }
}
