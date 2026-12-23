namespace DtPipe.Adapters.Iceberg;

/// <summary>What a catalog lends to open a store, and for how long.</summary>
internal interface IIcebergGrant
{
    /// <summary>When it stops working, or null when the catalog does not say.</summary>
    DateTimeOffset? Expires { get; }

    /// <summary>Whether it never ends, so it is never asked for again.</summary>
    bool Lasts { get; }
}

/// <summary>
/// A credential the catalog lends for a time, asked for again before it ends. Every request to the store reads it here:
/// a client that keeps a copy would outlive it.
/// </summary>
internal sealed class IcebergLease<T> where T : class, IIcebergGrant
{
    /// <summary>How long before its end a credential is renewed, at most: a request signed just before it is still taken.</summary>
    private static readonly TimeSpan Margin = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The least time between two demands: a host whose clock runs ahead takes every credential for an ended one, and would
    /// load the table at each request.
    /// </summary>
    private static readonly TimeSpan LeastWait = TimeSpan.FromSeconds(1);

    /// <summary>How long a temporary credential lasts when the catalog does not say: the shortest AWS STS gives.</summary>
    private static readonly TimeSpan UnsaidLifetime = TimeSpan.FromMinutes(15);

    private readonly Func<Task<T>> _renew;
    private readonly TimeProvider _clock;
    private readonly SemaphoreSlim _one = new(1, 1);
    private Held _held;

    /// <param name="first">The credential the catalog gave already.</param>
    /// <param name="renew">Asks the catalog for the next one.</param>
    /// <param name="clock">What the end is judged by.</param>
    public IcebergLease(T first, Func<Task<T>> renew, TimeProvider clock)
    {
        _renew = renew;
        _clock = clock;
        _held = Hold(first);
    }

    private sealed record Held(T Grant, DateTimeOffset RenewAt);

    /// <summary>The credential to sign a request with now.</summary>
    public async Task<T> CurrentAsync()
    {
        if (Current is { } grant) return grant;
        await _one.WaitAsync().ConfigureAwait(false);
        try
        {
            if (Current is { } renewed) return renewed;
            var held = Hold(await _renew().ConfigureAwait(false));
            Volatile.Write(ref _held, held);
            return held.Grant;
        }
        finally
        {
            _one.Release();
        }
    }

    private T? Current => Volatile.Read(ref _held) is var held && _clock.GetUtcNow() < held.RenewAt ? held.Grant : null;

    private Held Hold(T grant)
    {
        if (grant.Lasts) return new Held(grant, DateTimeOffset.MaxValue);

        var now = _clock.GetUtcNow();
        var end = grant.Expires ?? now + UnsaidLifetime;
        var early = (end - now) / 4;
        var renewAt = end - (early < Margin ? early : Margin);
        return new Held(grant, renewAt > now + LeastWait ? renewAt : now + LeastWait);
    }
}
