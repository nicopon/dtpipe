using System.Net;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// The start's line names the proxy a destination goes through, where that choice comes from and what answers a challenge, and
/// never a proxy address's user or password.
/// </summary>
public sealed class ProxyRouteTests
{
    private static readonly Uri Coordinator = new("https://coordinator.example/");

    [Fact]
    public void A_Proxy_Is_Named_Without_The_User_And_Password_Of_Its_Address()
    {
        var proxy = new WebProxy("http://CORP%5Csvc:s3cret@proxy.corp:8080") { Credentials = new NetworkCredential("CORP\\svc", "s3cret") };

        var route = ProxyRoute.Describe(Coordinator, proxy, ["HTTPS_PROXY"]);

        Assert.Equal("through http://proxy.corp:8080, as the environment (HTTPS_PROXY) decide, answering a challenge with the credentials of the proxy's address", route);
        Assert.DoesNotContain("s3cret", route);
        Assert.DoesNotContain("svc", route);
    }

    [Fact]
    public void A_Proxy_Without_Credentials_Is_Answered_With_The_Process_Identity()
    {
        var route = ProxyRoute.Describe(Coordinator, new WebProxy("http://proxy.corp:8080"), []);

        Assert.Equal("through http://proxy.corp:8080, as the system's settings decide, answering a challenge with the process's identity", route);
    }

    [Fact]
    public void A_Bypassed_Destination_Goes_Directly()
    {
        var proxy = new WebProxy("http://proxy.corp:8080") { BypassList = [@"coordinator\.example"] };

        Assert.Equal("directly, as the system's settings decide", ProxyRoute.Describe(Coordinator, proxy, []));
    }
}
