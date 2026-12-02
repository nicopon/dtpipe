using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>The keys of an object store that a glob location matches.</summary>
internal static class ObjectKeyListing
{
    /// <summary>
    /// The keys <paramref name="pattern"/> matches, in ordinal order. Throws when nothing matches. A listing
    /// failure is rewrapped without the SDK exception, whose text and inner chain can carry a credential.
    /// </summary>
    /// <param name="list">The store's keys under a prefix, or all of them when the prefix is null.</param>
    /// <param name="pattern">The key part of the location, with its wildcards.</param>
    /// <param name="displayUri">The location as a person reads it.</param>
    /// <param name="noun">What the store calls a key's content, for the refusal.</param>
    /// <param name="redact">Masks the connection's secrets in what the SDK says.</param>
    /// <param name="ct">The run's token.</param>
    public static async Task<IReadOnlyList<string>> MatchAsync(
        Func<string?, CancellationToken, IAsyncEnumerable<string>> list,
        string pattern,
        string displayUri,
        string noun,
        Func<string?, string> redact,
        CancellationToken ct)
    {
        var glob = new ObjectKeyGlob(pattern);
        var matches = new List<string>();
        try
        {
            await foreach (var key in list(glob.Prefix.Length == 0 ? null : glob.Prefix, ct).ConfigureAwait(false))
            {
                if (glob.IsMatch(key)) matches.Add(key);
            }
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            throw new OperationCanceledException(ct);
        }
        catch (Exception ex)
        {
            throw ObjectStorageFault.List(displayUri, redact, ex);
        }

        matches.Sort(StringComparer.Ordinal);
        if (matches.Count == 0)
        {
            throw new FileNotFoundException($"No {noun} matches '{displayUri}'.");
        }

        return matches;
    }
}
