using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR.Client;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// The control channel answers an authenticating proxy over both its transports, with the credentials of the system proxy's
/// address, else with its fallback, and goes directly where the system proxy bypasses; the token client answers it too. The
/// process's identity cannot answer the Basic challenge a test proxy can make, so a named credential stands in as the fallback.
/// </summary>
public sealed class ProcessProxyTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly NetworkCredential Fallback = new("node", "fallback");

    [Fact]
    public async Task The_Channels_WebSocket_Answers_The_Proxy_With_The_Fallback()
    {
        using var proxy = new ChallengingProxy();
        var processProxy = new ProcessProxy(() => new WebProxy(proxy.Address), Fallback);

        await StartAsync("https://coordinator.example/nodes", processProxy, webSocketOnly: true);

        Assert.Contains("CONNECT coordinator.example:443 HTTP/1.1 [node:fallback]", proxy.Requests);
    }

    [Fact]
    public async Task The_Channels_Negotiation_Answers_The_Proxy_With_The_Fallback()
    {
        using var proxy = new ChallengingProxy();
        var processProxy = new ProcessProxy(() => new WebProxy(proxy.Address), Fallback);

        await StartAsync("http://coordinator.example/nodes", processProxy, webSocketOnly: false);

        Assert.Contains(proxy.Requests, request => request.StartsWith("POST http://coordinator.example/nodes/negotiate", StringComparison.Ordinal)
            && request.EndsWith("[node:fallback]", StringComparison.Ordinal));
    }

    [Fact]
    public async Task The_Credentials_Of_The_Proxys_Address_Win_Over_The_Fallback()
    {
        using var proxy = new ChallengingProxy();
        var processProxy = new ProcessProxy(() => new WebProxy(proxy.Address) { Credentials = new NetworkCredential("CORP\\svc", "configured") }, Fallback);

        await StartAsync("https://coordinator.example/nodes", processProxy, webSocketOnly: true);

        Assert.Contains("CONNECT coordinator.example:443 HTTP/1.1 [CORP\\svc:configured]", proxy.Requests);
        Assert.DoesNotContain(proxy.Requests, request => request.EndsWith("[node:fallback]", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_Destination_The_System_Proxy_Bypasses_Never_Reaches_The_Proxy()
    {
        using var proxy = new ChallengingProxy();
        var processProxy = new ProcessProxy(() => new WebProxy(proxy.Address) { BypassList = [@"coordinator\.invalid"] }, Fallback);

        await StartAsync("https://coordinator.invalid/nodes", processProxy, webSocketOnly: true);

        Assert.Empty(proxy.Requests);
    }

    [Fact]
    public void The_Token_Client_Answers_The_Proxy_With_The_Process_Identity()
    {
        using var handler = OidcTokenClient.NewHandler();

        Assert.Same(CredentialCache.DefaultCredentials, handler.DefaultProxyCredentials);
        Assert.Null(handler.Proxy);
    }

    private static async Task StartAsync(string url, IWebProxy processProxy, bool webSocketOnly)
    {
        await using var hub = new HubConnectionBuilder()
            .WithUrl(url, o =>
            {
                o.Proxy = processProxy;
                if (webSocketOnly)
                {
                    o.SkipNegotiation = true;
                    o.Transports = HttpTransportType.WebSockets;
                }
            })
            .Build();

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bounded.CancelAfter(TimeSpan.FromSeconds(10));
        await Assert.ThrowsAnyAsync<Exception>(() => hub.StartAsync(bounded.Token));
    }

    /// <summary>
    /// A forward proxy that asks for Basic credentials and refuses whatever presents them, recording each request line with the
    /// credentials it carried.
    /// </summary>
    private sealed class ChallengingProxy : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly List<string> _requests = [];

        public ChallengingProxy()
        {
            _listener.Start();
            _ = AcceptAsync();
        }

        public Uri Address => new($"http://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}");

        public IReadOnlyList<string> Requests
        {
            get { lock (_requests) return [.. _requests]; }
        }

        public void Dispose() => _listener.Stop();

        private async Task AcceptAsync()
        {
            while (true)
            {
                TcpClient client;
                try { client = await _listener.AcceptTcpClientAsync(); }
                catch (Exception) { return; }
                _ = AnswerAsync(client);
            }
        }

        private async Task AnswerAsync(TcpClient client)
        {
            using var _ = client;
            var stream = client.GetStream();
            var head = new StringBuilder();
            var buffer = new byte[4096];
            while (!head.ToString().Contains("\r\n\r\n", StringComparison.Ordinal))
            {
                var read = await stream.ReadAsync(buffer);
                if (read == 0) return;
                head.Append(Encoding.ASCII.GetString(buffer, 0, read));
            }

            var lines = head.ToString().Split("\r\n");
            var credentials = lines.FirstOrDefault(l => l.StartsWith("Proxy-Authorization: Basic ", StringComparison.OrdinalIgnoreCase)) is { } header
                ? Encoding.UTF8.GetString(Convert.FromBase64String(header["Proxy-Authorization: Basic ".Length..].Trim()))
                : null;
            lock (_requests) _requests.Add(credentials is null ? lines[0] : $"{lines[0]} [{credentials}]");

            var answer = credentials is null
                ? "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                : "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            await stream.WriteAsync(Encoding.ASCII.GetBytes(answer));
        }
    }
}
