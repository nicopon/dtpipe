namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// Every request to a REST catalog, held to what the library's client leaves open: how long it may take, its answer's body
/// included, since a server that never answers would hold the run for ever, and which server may be asked for a token.
/// </summary>
/// <remarks>
/// <para>
/// A request past the limit fails as a dropped connection does (<see cref="HttpRequestException"/>), never as a cancellation:
/// the client then tries a read again, and after a commit looks for the run's snapshot before it says that the outcome is
/// unknown. It takes a cancellation for the run's own and does neither.
/// </para>
/// <para>
/// The client takes the address of its token server from the catalog's configuration before the one it was given, and would
/// send the user's client secret there. Its requests for a token go to the one given instead: a refusal would be lost, since
/// the client tries again, then goes on with the token that ended.
/// </para>
/// </remarks>
/// <param name="transport">What carries the requests. It is disposed with this handler.</param>
/// <param name="limit">How long one request may take. The client tries a read again up to five times, each under this limit.</param>
/// <param name="tokens">Where every token is asked for, or null to let the catalog say.</param>
internal sealed class IcebergCatalogRequests(HttpMessageHandler transport, TimeSpan limit, Uri? tokens = null) : DelegatingHandler(transport)
{
    public static readonly TimeSpan Default = TimeSpan.FromSeconds(30);

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        if (tokens is not null && AsksForAToken(request)) request.RequestUri = tokens;

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(limit);
        HttpResponseMessage? response = null;
        try
        {
            response = await base.SendAsync(request, bounded.Token).ConfigureAwait(false);
            await response.Content.LoadIntoBufferAsync(bounded.Token).ConfigureAwait(false);
            return response;
        }
        catch (Exception ex)
        {
            response?.Dispose();
            if (ex is OperationCanceledException && !ct.IsCancellationRequested)
                throw new HttpRequestException($"the catalog did not answer within {limit.TotalSeconds:0.#} seconds", ex);
            throw;
        }
    }

    // The protocol sends a form for a token and JSON for everything else.
    private static bool AsksForAToken(HttpRequestMessage request)
        => request.Content?.Headers.ContentType?.MediaType == "application/x-www-form-urlencoded";
}
