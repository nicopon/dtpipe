using System.Net;
using System.Net.Sockets;
using DtPipe.Coordinator.Server;
using DtPipe.Coordinator.Server.Access;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// A node gets its token with a key from the coordinator's own issuer through the client it uses for any provider, unchanged:
/// <c>Oidc:Authority</c> names the coordinator, or, left out, the coordinator's metadata names its issuer first when it trusts no
/// provider; the key is the client secret, or <c>@path</c> to the file that holds it.
/// </summary>
public sealed class KeyTokenTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_Node_Exchanges_Its_Key_At_The_Coordinator_With_Its_Ordinary_Token_Client()
    {
        var port = KestrelCoordinator.FreePort();
        var url = $"http://127.0.0.1:{port}";
        var state = Path.Combine(Path.GetTempPath(), "key-token-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var coordinator = new KestrelCoordinator(url, state);
            coordinator.UseKestrel(port);
            coordinator.StartServer();
            var rights = coordinator.Services.GetRequiredService<RightsStore>();
            rights.AddIdentity(new Identity("edge", "edge", "", ["crm"]) { Auth = new IdentityAuth(AuthModes.Key, []) });
            var (key, _) = rights.AddKey("edge", null, null);

            using var tokens = new OidcTokenClient(new NodeOidcOptions { Authority = url, ClientSecret = key.Reveal() }, "edge", url);
            var token = await tokens.GetAsync();

            using var http = new HttpClient();
            http.DefaultRequestHeaders.Authorization = new("Bearer", token);
            using var negotiated = await http.PostAsync(url + "/node-channel/negotiate?negotiateVersion=1", null, Ct);
            Assert.Equal(HttpStatusCode.OK, negotiated.StatusCode);
        }
        finally
        {
            if (Directory.Exists(state)) Directory.Delete(state, recursive: true);
        }
    }

    [Fact]
    public async Task A_Node_With_No_Authority_Finds_The_Issuer_Of_A_Coordinator_That_Trusts_No_Provider_And_Reads_Its_Key_From_A_File()
    {
        var port = KestrelCoordinator.FreePort();
        var url = $"http://127.0.0.1:{port}";
        var state = Path.Combine(Path.GetTempPath(), "key-token-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(state);
        var keyFile = Path.Combine(state, "runner.key");
        await File.WriteAllTextAsync(keyFile, ClearKey.New("runner").Reveal() + "\n", Ct);
        try
        {
            // The coordinator and the node read the same file, as a deployment's bootstrap service would give it to both.
            using var coordinator = new KestrelCoordinator(url, state, provider: false, new Dictionary<string, string>
            {
                ["Identities:0:Id"] = "runner",
                ["Identities:0:Groups:0"] = "runners",
                ["Identities:0:Key"] = "@" + keyFile,
            });
            coordinator.UseKestrel(port);
            coordinator.StartServer();

            using var tokens = new OidcTokenClient(new NodeOidcOptions { ClientSecret = "@" + keyFile }, "runner", url);
            var token = await tokens.GetAsync();

            Assert.Equal(url, new Microsoft.IdentityModel.JsonWebTokens.JsonWebToken(token).Issuer);
            using var http = new HttpClient();
            http.DefaultRequestHeaders.Authorization = new("Bearer", token);
            using var negotiated = await http.PostAsync(url + "/node-channel/negotiate?negotiateVersion=1", null, Ct);
            Assert.Equal(HttpStatusCode.OK, negotiated.StatusCode);
        }
        finally
        {
            if (Directory.Exists(state)) Directory.Delete(state, recursive: true);
        }
    }

    [Fact]
    public async Task A_Key_Beside_A_Provider_Is_Exchanged_At_The_Coordinator_Under_The_Identity_It_Names()
    {
        // The coordinator names the provider first and its own issuer second; the node gives no Authority, and a name that is not the identity's.
        await WithKeyedCoordinatorAsync(async (url, key) =>
        {
            using var tokens = new OidcTokenClient(new NodeOidcOptions { ClientSecret = key }, "not-the-identity", url);

            Assert.Equal("edge", tokens.ClientId);
            var token = await tokens.GetAsync();

            Assert.Equal(url, new Microsoft.IdentityModel.JsonWebTokens.JsonWebToken(token).Issuer);
            using var http = new HttpClient();
            http.DefaultRequestHeaders.Authorization = new("Bearer", token);
            using var negotiated = await http.PostAsync(url + "/node-channel/negotiate?negotiateVersion=1", null, Ct);
            Assert.Equal(HttpStatusCode.OK, negotiated.StatusCode);
        });
    }

    [Fact]
    public async Task A_Key_Beside_A_Provider_Matches_The_Coordinators_Issuer_Across_Case_And_Default_Port()
    {
        await WithKeyedCoordinatorAsync(async (url, key) =>
        {
            var upperHost = url.Replace("http://", "HTTP://", StringComparison.Ordinal);
            using var tokens = new OidcTokenClient(new NodeOidcOptions { ClientSecret = key }, "not-the-identity", upperHost);

            var token = await tokens.GetAsync();
            Assert.Equal(url, new Microsoft.IdentityModel.JsonWebTokens.JsonWebToken(token).Issuer);
        });
    }

    [Fact]
    public async Task A_Key_Is_Never_Sent_To_An_Issuer_Chosen_Among_Several_That_Is_Not_The_Coordinators()
    {
        await WithKeyedCoordinatorAsync(async (url, key) =>
        {
            // The node reaches the coordinator at another spelling of its address than the issuer it names: the metadata lists the
            // provider and the key issuer, and neither is "here".
            var elsewhere = url.Replace("127.0.0.1", "localhost");
            using var tokens = new OidcTokenClient(new NodeOidcOptions { ClientSecret = key }, "edge", elsewhere);

            var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => tokens.GetAsync());

            Assert.Contains("Oidc:Authority", refused.Message);
            Assert.DoesNotContain(key, refused.Message);
        });
    }

    [Fact]
    public async Task A_Key_Goes_To_The_Only_Issuer_A_Coordinator_Names_Though_The_Node_Reaches_It_At_Another_Address()
    {
        var port = KestrelCoordinator.FreePort();
        var url = $"http://127.0.0.1:{port}";
        var state = Path.Combine(Path.GetTempPath(), "key-token-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(state);
        var keyFile = Path.Combine(state, "runner.key");
        var key = ClearKey.New("runner").Reveal();
        await File.WriteAllTextAsync(keyFile, key + "\n", Ct);
        try
        {
            using var coordinator = new KestrelCoordinator(url, state, provider: false, new Dictionary<string, string>
            {
                ["Identities:0:Id"] = "runner",
                ["Identities:0:Groups:0"] = "runners",
                ["Identities:0:Key"] = "@" + keyFile,
            });
            coordinator.UseKestrel(port);
            coordinator.StartServer();

            using var tokens = new OidcTokenClient(new NodeOidcOptions { ClientSecret = key }, "runner", url.Replace("127.0.0.1", "localhost"));
            var token = await tokens.GetAsync();

            Assert.Equal(url, new Microsoft.IdentityModel.JsonWebTokens.JsonWebToken(token).Issuer);
        }
        finally
        {
            if (Directory.Exists(state)) Directory.Delete(state, recursive: true);
        }
    }

    [Fact]
    public void A_Secret_Read_From_A_File_Names_Neither_The_File_Nor_What_It_Holds()
    {
        var dir = Path.Combine(Path.GetTempPath(), "node-secret-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var file = Path.Combine(dir, "secret");
            File.WriteAllText(file, "  s3cret\n");
            Assert.Equal("s3cret", SecretReference.Read("@" + file, "DtPipeNode:Oidc:ClientSecret"));
            Assert.Equal("plain", SecretReference.Read("plain", "DtPipeNode:Oidc:ClientSecret"));

            var pasted = ClearKey.New("runner").Reveal();
            var missing = Assert.Throws<InvalidOperationException>(() => SecretReference.Read("@" + pasted, "DtPipeNode:Oidc:ClientSecret"));
            Assert.Contains("DtPipeNode:Oidc:ClientSecret names a file (@…) that cannot be read", missing.Message);
            Assert.DoesNotContain(pasted, missing.Message);
            File.WriteAllText(file, " \n");
            Assert.Contains("is empty", Assert.Throws<InvalidOperationException>(() => SecretReference.Read("@" + file, "DtPipeNode:Oidc:ClientSecret")).Message);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }
    private static async Task WithKeyedCoordinatorAsync(Func<string, string, Task> body)
    {
        var port = KestrelCoordinator.FreePort();
        var url = $"http://127.0.0.1:{port}";
        var state = Path.Combine(Path.GetTempPath(), "key-token-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var coordinator = new KestrelCoordinator(url, state);
            coordinator.UseKestrel(port);
            coordinator.StartServer();
            var rights = coordinator.Services.GetRequiredService<RightsStore>();
            rights.AddIdentity(new Identity("edge", "edge", "", ["crm"]) { Auth = new IdentityAuth(AuthModes.Key, []) });
            var (key, _) = rights.AddKey("edge", null, null);
            await body(url, key.Reveal());
        }
        finally
        {
            if (Directory.Exists(state)) Directory.Delete(state, recursive: true);
        }
    }

    [Fact]
    public async Task The_control_hub_reuses_a_valid_token_until_invalidated_and_the_data_plane_asks_a_fresh_one_each_time()
    {
        await WithKeyedCoordinatorAsync(async (url, key) =>
        {
            var asked = 0;
            using var tokens = new OidcTokenClient(new NodeOidcOptions
            {
                Authority = url,
                ClientSecretProvider = _ =>
                {
                    Interlocked.Increment(ref asked);
                    return ValueTask.FromResult(key);
                },
            }, "edge", url);

            var first = await NodeAgent.TokenAsync(tokens);
            var second = await NodeAgent.TokenAsync(tokens);
            Assert.NotEmpty(first);
            Assert.Equal(first, second);
            Assert.Equal(1, asked);

            tokens.Invalidate();
            Assert.NotEmpty(await NodeAgent.TokenAsync(tokens));
            Assert.Equal(2, asked);

            // TransportR asks again after a 401 and at a renewal: each ask reaches the provider.
            await NodeAgent.DataPlaneTokenAsync(tokens, Ct);
            await NodeAgent.DataPlaneTokenAsync(tokens, Ct);
            Assert.Equal(4, asked);
        });
    }

    [Fact]
    public async Task GetAsync_propagates_cancellation_token()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        using var tokens = new OidcTokenClient(new NodeOidcOptions { Authority = "http://127.0.0.1:1", ClientSecret = "s" }, "edge", "http://127.0.0.1:1");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => tokens.GetAsync(ct: cts.Token));
    }

    [Fact]
    public async Task A_provider_is_asked_for_each_token_so_a_rotated_key_is_the_one_a_retry_presents()
    {
        await WithKeyedCoordinatorAsync(async (url, key) =>
        {
            var asked = 0;
            // The first answer is a key the coordinator does not know (the one before the rotation); the next is the key it holds.
            using var tokens = new OidcTokenClient(new NodeOidcOptions
            {
                Authority = url,
                ClientSecretProvider = _ => ValueTask.FromResult(Interlocked.Increment(ref asked) == 1 ? ClearKey.New("edge").Reveal() : key),
            }, "edge", url);

            await Assert.ThrowsAsync<TokenRefusedException>(() => tokens.GetAsync());
            Assert.NotEmpty(await tokens.GetAsync(fresh: true));
            Assert.Equal(2, asked);
        });
    }

    [Fact]
    public async Task A_provider_that_fails_or_answers_nothing_stops_the_token_without_its_detail_in_the_message()
    {
        await WithKeyedCoordinatorAsync(async (url, _) =>
        {
            using var failing = new OidcTokenClient(new NodeOidcOptions
            {
                Authority = url,
                ClientSecretProvider = _ => throw new HttpRequestException("vault answered: secret-in-the-detail"),
            }, "edge", url);
            var failed = await Assert.ThrowsAsync<InvalidOperationException>(() => failing.GetAsync());
            Assert.Contains("HttpRequestException", failed.Message);
            Assert.DoesNotContain("secret-in-the-detail", failed.Message);
            Assert.IsType<HttpRequestException>(failed.InnerException);

            using var empty = new OidcTokenClient(new NodeOidcOptions { Authority = url, ClientSecretProvider = _ => ValueTask.FromResult("") }, "edge", url);
            Assert.Contains("empty secret", (await Assert.ThrowsAsync<InvalidOperationException>(() => empty.GetAsync())).Message);
        });
    }

    [Fact]
    public async Task A_provider_secret_that_begins_with_an_at_sign_is_text_and_not_a_path()
    {
        await WithKeyedCoordinatorAsync(async (url, _) =>
        {
            using var tokens = new OidcTokenClient(new NodeOidcOptions { Authority = url, ClientSecretProvider = _ => ValueTask.FromResult("@not-a-file") }, "edge", url);

            // Refused as a wrong key by the coordinator: it was sent, and no file was looked for.
            await Assert.ThrowsAsync<TokenRefusedException>(() => tokens.GetAsync());
        });
    }

    [Fact]
    public void A_secret_file_setting_names_itself_in_a_failure()
    {
        var dir = Path.Combine(Path.GetTempPath(), "node-secret-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var file = Path.Combine(dir, "secret");
            File.WriteAllText(file, " s3cret\n");
            new OidcTokenClient(new NodeOidcOptions { ClientSecretFile = file }, "edge", "http://127.0.0.1:1").Dispose();

            var missing = Assert.Throws<InvalidOperationException>(
                () => new OidcTokenClient(new NodeOidcOptions { ClientSecretFile = Path.Combine(dir, "absent") }, "edge", "http://127.0.0.1:1"));
            Assert.Contains("DtPipeNode:Oidc:ClientSecretFile names a file that cannot be read", missing.Message);
            Assert.DoesNotContain(dir, missing.Message);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }
}
