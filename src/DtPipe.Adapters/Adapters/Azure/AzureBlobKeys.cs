using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Azure;

/// <summary>Lists the blobs of a container that a glob location matches.</summary>
internal static class AzureBlobKeys
{
    /// <summary>
    /// The keys <paramref name="uri"/> matches, in ordinal order. Throws when nothing matches.
    /// A listing failure is rewrapped without the SDK exception: its text and inner chain can carry
    /// a SAS signature, so only the redacted message survives.
    /// </summary>
    public static async Task<IReadOnlyList<string>> ListAsync(
        BlobContainerClient container,
        AzureBlobUri uri,
        Func<string?, string> redact,
        CancellationToken ct)
    {
        var glob = new ObjectKeyGlob(uri.Key);
        var matches = new List<string>();
        try
        {
            await foreach (var item in container.GetBlobsAsync(
                BlobTraits.None,
                BlobStates.None,
                prefix: string.IsNullOrEmpty(glob.Prefix) ? null : glob.Prefix,
                cancellationToken: ct).ConfigureAwait(false))
            {
                if (glob.IsMatch(item.Name))
                {
                    matches.Add(item.Name);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new InvalidOperationException($"Failed to list '{uri.DisplayUri}': {redact(ex.Message)}");
        }

        matches.Sort(StringComparer.Ordinal);
        if (matches.Count == 0)
        {
            throw new System.IO.FileNotFoundException($"No blob matches '{uri.DisplayUri}'.");
        }

        return matches;
    }
}
