using System.Net.Http.Headers;
using System.Text.Json;

namespace DtPipe.Cli.Agent;

/// <summary>The HTTP connection of the model clients, and the listing of models each asks its server for.</summary>
internal static class LlmHttp
{
    private static readonly TimeSpan ListingTimeout = TimeSpan.FromSeconds(10);

    internal static readonly HttpClient Shared = Unbounded(new SocketsHttpHandler
    {
        AllowAutoRedirect = false,
        UseCookies = false,
        PooledConnectionLifetime = TimeSpan.FromMinutes(2),
    });

    /// <summary>
    /// A client without a deadline of its own. <see cref="HttpClient"/>'s default is 100 s and whichever expires first wins, so
    /// <c>--llm-timeout</c> would stop mattering above it while the failure still reported the flag's value.
    /// </summary>
    internal static HttpClient Unbounded(HttpMessageHandler handler) => new(handler, disposeHandler: false) { Timeout = Timeout.InfiniteTimeSpan };

    /// <summary>
    /// The models the server lists at <paramref name="url"/>: the <paramref name="name"/> of each item of its <paramref name="list"/>.
    /// An <see cref="HttpRequestException"/> says it did not answer in time or refused.
    /// </summary>
    internal static async Task<List<string>> ListModelsAsync(
        this HttpClient http, string url, string list, string name, string? key, CancellationToken ct)
    {
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(ListingTimeout);
        try
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, url);
            if (!string.IsNullOrEmpty(key)) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", key);
            using var response = await http.SendAsync(request, bounded.Token);
            if (!response.IsSuccessStatusCode) throw new HttpRequestException($"{url} answered {(int)response.StatusCode}.");

            using var answer = JsonDocument.Parse(await response.Content.ReadAsStringAsync(bounded.Token));
            if (!answer.RootElement.TryGetProperty(list, out var models) || models.ValueKind != JsonValueKind.Array) return [];
            return models.EnumerateArray()
                .Select(model => model.TryGetProperty(name, out var text) && text.ValueKind == JsonValueKind.String ? text.GetString()! : "")
                .Where(text => text.Length > 0)
                .ToList();
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new HttpRequestException("no answer in time");
        }
    }
}
