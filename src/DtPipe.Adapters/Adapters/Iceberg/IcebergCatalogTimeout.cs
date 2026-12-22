namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// Bounds each request to a REST catalog, its answer's body included: the library's client sets no limit of its own, and a
/// server that never answers would hold the run for ever.
/// </summary>
/// <remarks>
/// A request past the limit fails as a dropped connection does (<see cref="HttpRequestException"/>), never as a cancellation:
/// the client then tries a read again, and after a commit looks for the run's snapshot before it says that the outcome is
/// unknown. It takes a cancellation for the run's own and does neither.
/// </remarks>
/// <param name="transport">What carries the requests. It is disposed with this handler.</param>
/// <param name="limit">How long one request may take. The client tries a read again up to five times, each under this limit.</param>
internal sealed class IcebergCatalogTimeout(HttpMessageHandler transport, TimeSpan limit) : DelegatingHandler(transport)
{
    public static readonly TimeSpan Default = TimeSpan.FromSeconds(30);

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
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
}
