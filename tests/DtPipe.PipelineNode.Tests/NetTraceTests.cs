using System.Net;
using System.Net.Sockets;
using System.Text;
using DtPipe.PipelineNode.Launcher;
using Xunit;

namespace DtPipe.PipelineNode.Tests;

/// <summary>
/// The network trace holds what a proxy diagnosis needs, a challenge and its answer among it, and none of the credentials that
/// crossed: no token, no proxy password, no authorization blob, no secret parameter.
/// </summary>
public sealed class NetTraceTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private const string Jwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJub2RlIn0.c2lnbmF0dXJl";

    private const string KeySecret = "yMnKy8zNzs_Q0dLT1NXW19jZ2tvc3d7f4OHi4-Tl5uc";

    private const string IdentityKey = "dtp_node-a_" + KeySecret;

    [Theory]
    [InlineData("Authorization: Bearer " + Jwt, "Authorization: <redacted>")]
    [InlineData("header=Proxy-Authorization: NTLM TlRMTVNTUAADAAAAGAAYAGgAAAA=", "header=Proxy-Authorization: <redacted>")]
    [InlineData("challenge: Negotiate YIIGhgYGKwYBBQUCoIIGejCCBnag", "challenge: Negotiate <redacted>")]
    [InlineData("challenge: NTLM, Negotiate, Basic realm=\"corp\"", "challenge: NTLM, Negotiate, Basic realm=\"corp\"")]
    [InlineData("blob TlRMTVNTUAABAAAAB4IIog== seen", "blob <auth-blob> seen")]
    [InlineData("token " + Jwt + " used", "token <jwt> used")]
    [InlineData("proxy http://CORP%5Csvc:S3cret%21@proxy.corp:8080/", "proxy http://<userinfo>@proxy.corp:8080/")]
    [InlineData("secret dtp_edge_9f8e7d6c5b4a", "secret dtp_<redacted>")]
    [InlineData("path=/nodes?id=1&access_token=abc.def&x=2", "path=/nodes?id=1&access_token=<redacted>&x=2")]
    [InlineData("answer oYIBGzCCARegAwoBAaEMBgorBgEEAYI3AgIKooIBAASCAPwEAQAAAA== sent", "answer <base64> sent")]
    [InlineData("thumbprint 3B1EFD3A66EA28B16697394703A72CA340A05BD5 kept", "thumbprint 3B1EFD3A66EA28B16697394703A72CA340A05BD5 kept")]
    [InlineData("pathAndQuery=/transportr/api/client/75093645-177b-4382-b434-d394ef8afcad/presence/9f1c2e4b7a8d4c6e9b0a1f2e3d4c5b6a",
        "pathAndQuery=/transportr/api/client/75093645-177b-4382-b434-d394ef8afcad/presence/9f1c2e4b7a8d4c6e9b0a1f2e3d4c5b6a")]
    public void Redact_Removes_Every_Credential_And_Keeps_A_Challenges_Schemes(string line, string redacted) =>
        Assert.Equal(redacted, NetTrace.Redact(line));

    [Theory]
    [InlineData("db_password=s3cr3t&x=1", "s3cr3t")]
    [InlineData("X_Client_Secret=s3cr3t", "s3cr3t")]
    [InlineData("proxyPassword=s3cr3t", "s3cr3t")]
    [InlineData("s3_secret_access_key=s3cr3t", "s3cr3t")]
    [InlineData("SharedAccessSignature=s3cr3t", "s3cr3t")]
    [InlineData("token=" + IdentityKey, KeySecret)]
    [InlineData("keydtp_node-a_" + KeySecret, KeySecret)]
    [InlineData("x_" + IdentityKey + "_y", KeySecret)]
    [InlineData("xAuthorization: Bearer s3cr3tvalue", "s3cr3tvalue")]
    [InlineData("xBearer s3cr3tvalue", "s3cr3tvalue")]
    [InlineData("xTlRMTVNTUAABAAAAB4IIog==", "TlRMTVNTUAABAAAAB4IIog")]
    [InlineData("xYIIGhgYGKwYBBQUCoIIGejCCBnag", "YIIGhgYGKwYBBQUCoIIGejCCBnag")]
    [InlineData("x" + Jwt, "c2lnbmF0dXJl")]
    [InlineData("xhttp://CORP:S3cret@proxy.corp:8080/", "S3cret")]
    public void Redact_Hides_A_Credential_Whatever_Stands_Before_It(string line, string secret) =>
        Assert.DoesNotContain(secret, NetTrace.Redact(line));

    [Theory]
    [InlineData("count=5&user=bob&path=/a_b")]
    [InlineData("host=proxy.corp port=8080 realm=corp")]
    public void Redact_Keeps_A_Parameter_Whose_Name_Is_Not_Sensitive(string line) =>
        Assert.Equal(line, NetTrace.Redact(line));

    [Fact]
    public async Task A_Proxied_Request_Leaves_Its_Challenge_In_The_Trace_And_None_Of_Its_Credentials()
    {
        using var proxy = new ChallengingProxy();
        var path = Path.Combine(Path.GetTempPath(), $"net-trace-{Guid.NewGuid():N}.log");
        try
        {
            using (NetTrace.Start(path))
            {
                var address = new UriBuilder(proxy.Address) { UserName = "CORP%5Csvc", Password = "S3cretPw%21" }.Uri;
                using var handler = new SocketsHttpHandler { Proxy = new WebProxy(address) { Credentials = new NetworkCredential("CORP\\svc", "S3cretPw!") } };
                using var http = new HttpClient(handler);
                using var request = new HttpRequestMessage(HttpMethod.Get, "http://hub.example:5000/api?access_token=topsecret");
                request.Headers.Authorization = new("Bearer", Jwt);
                using var response = await http.SendAsync(request, Ct);
                Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
            }

            var trace = await File.ReadAllTextAsync(path, Ct);
            Assert.Contains("407", trace);
            Assert.Contains("hub.example", trace);
            foreach (var secret in new[] { "S3cretPw", Convert.ToBase64String(Encoding.UTF8.GetBytes("CORP\\svc:S3cretPw!")), Jwt, "topsecret" })
                Assert.DoesNotContain(secret, trace);
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>A forward proxy that asks for Basic credentials and refuses whatever presents them.</summary>
    private sealed class ChallengingProxy : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);

        public ChallengingProxy()
        {
            _listener.Start();
            _ = AcceptAsync();
        }

        public Uri Address => new($"http://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}");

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

        private static async Task AnswerAsync(TcpClient client)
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

            var answer = head.ToString().Contains("Proxy-Authorization:", StringComparison.OrdinalIgnoreCase)
                ? "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                : "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            await stream.WriteAsync(Encoding.ASCII.GetBytes(answer));
        }
    }
}
