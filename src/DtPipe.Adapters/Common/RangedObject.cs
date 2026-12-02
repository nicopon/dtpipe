using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>The size of an object and the token naming its current version, such as an ETag.</summary>
internal sealed record ObjectHead(long Length, string? Version);

/// <summary>An object of a store that serves byte ranges.</summary>
internal interface IRangedObject
{
    Task<ObjectHead> HeadAsync(CancellationToken ct);

    /// <summary>
    /// Fills <paramref name="destination"/> with the bytes from <paramref name="offset"/> of the version
    /// <paramref name="head"/> names. Throws <see cref="ObjectChangedException"/> when the object is no
    /// longer that version, and an <see cref="IOException"/> or an <see cref="HttpRequestException"/> for a
    /// transport fault that another attempt may pass.
    /// </summary>
    Task ReadRangeAsync(ObjectHead head, long offset, Memory<byte> destination, CancellationToken ct);
}

/// <summary>The object is no longer the version its head named.</summary>
internal sealed class ObjectChangedException : Exception;
