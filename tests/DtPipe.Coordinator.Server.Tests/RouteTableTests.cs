using System.Net;
using System.Net.Http.Json;
using System.Text.RegularExpressions;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using TransportR;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// The server's route table as the framework holds it: each endpoint with its methods, its pattern and what authorizes it. The
/// server's own routes are literals, so a route that moves, loses a policy or leaves its group changes a line here. The routes
/// TransportR maps are built from <see cref="WireRoutes"/>, so a segment it renames follows the constant and a route it adds
/// or drops changes a line, which is not a defect of the server. The node channel's hub is in it too. Every
/// route that changes something answers 403, naming the CSRF header, to a request without it.
/// </summary>
public sealed class RouteTableTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Every endpoint, one line each: <c>METHODS pattern [authorization]</c>, sorted.</summary>
    private static IReadOnlyList<string> TableOf(CoordinatorHost host)
    {
        using var _ = host.CreateClient();
        return host.Services.GetRequiredService<EndpointDataSource>().Endpoints.OfType<RouteEndpoint>()
            .Select(e =>
            {
                var methods = e.Metadata.GetMetadata<HttpMethodMetadata>()?.HttpMethods is { Count: > 0 } m ? string.Join("+", m.Order()) : "*";
                var authorization = e.Metadata.GetOrderedMetadata<IAuthorizeData>()
                    .Select(a => a.Policy ?? (a.Roles is { Length: > 0 } roles ? "roles:" + roles : "default"))
                    .ToList();
                var anonymous = e.Metadata.GetMetadata<IAllowAnonymous>() is not null;
                return $"{methods} {e.RoutePattern.RawText} [{(anonymous ? "anonymous" : authorization.Count == 0 ? "none" : string.Join(" > ", authorization))}]";
            })
            .Order(StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>A control-plane route as the framework holds it: TransportR maps it under <see cref="WireRoutes.ClientBase"/>, itself under <see cref="DataPlaneRoutes.Prefix"/>, leading slash included.</summary>
    private static string ClientRoute(string method, string tail) =>
        $"{method} {DataPlaneRoutes.Prefix}{WireRoutes.ClientBase}/{{clientId:guid}}/{tail} [default]";

    /// <summary>A data-plane route as the framework holds it, likewise under <see cref="WireRoutes.StreamBase"/>.</summary>
    private static string StreamRoute(string method, string tail) =>
        $"{method} {DataPlaneRoutes.Prefix}{WireRoutes.StreamBase}/{{transferId}}/{tail} [default]";

    private static readonly string[] Expected = [
        "* /node-channel [default]",
        "* /node-channel/negotiate [default]",
        "DELETE /api/deployments/{id} [reader > designer]",
        "DELETE /api/library/{id} [reader > designer]",
        "DELETE /api/library/{id}/cursors/{alias} [reader > designer]",
        "DELETE /api/rights/identities/{id} [reader > admin]",
        "GET /.well-known/oauth-protected-resource [none]",
        "GET /account/denied [none]",
        "GET /account/login [none]",
        "GET /account/logout [none]",
        "GET /api/bricks [reader]",
        "GET /api/bricks/{node}/{id}/text [reader > designer]",
        "GET /api/bricks/{node}/{id}/usage [reader]",
        "GET /api/catalog [reader]",
        "GET /api/cursors [reader]",
        "GET /api/deployments [reader]",
        "GET /api/events [reader]",
        "GET /api/flow-matrix [reader]",
        "GET /api/health [reader]",
        "GET /api/info [signed-in]",
        "GET /api/library [reader]",
        "GET /api/library/{id} [reader]",
        "GET /api/library/{id}/at/{commit} [reader]",
        "GET /api/library/{id}/cursors [reader]",
        "GET /api/library/{id}/history [reader]",
        "GET /api/library/{id}/plan [reader]",
        "GET /api/me [signed-in]",
        "GET /api/nodes [reader]",
        "GET /api/nodes/topology [reader]",
        "GET /api/rights [reader]",
        "GET /api/rights/identities/{id}/keys [reader > admin]",
        "GET /api/runs [reader]",
        "GET /api/runs/last [reader]",
        "GET /api/runs/queue [reader]",
        "GET /api/runs/{id} [reader]",
        "GET /api/state [reader]",
        "GET /health/pipelines [monitor]",
        "GET /health/pipelines/{id} [monitor]",
        "GET /health/runs [monitor]",
        "GET /health/runs/{id} [monitor]",
        "GET /healthz [none]",
        "GET /livez [none]",
        "GET /service/runs/{id} [launcher]",
        ClientRoute("GET", WireRoutes.EventsSegment),
        ClientRoute("GET", WireRoutes.ReceiversSegment),
        ProbeRoute("GET"),
        StreamRoute("GET", "receive"),
        StreamRoute("GET", "send"),
        "POST /api/bricks/recognize [reader]",
        "POST /api/bricks/{node}/{id}/preview [reader > designer]",
        "POST /api/bricks/{node}/{id}/sample [reader > designer]",
        "POST /api/edges/protections [reader]",
        "POST /api/library/{id}/deploy [reader > designer]",
        "POST /api/rights/identities [reader > admin]",
        "POST /api/rights/identities/{id}/keys [reader > admin]",
        "POST /api/rights/identities/{id}/keys/{keyId}/revoke [reader > admin]",
        "POST /api/rights/identities/{id}/reconnect [reader > admin]",
        "POST /api/rights/matrix/edges [reader > admin]",
        "POST /api/rights/pending/{subject}/accept [reader > admin]",
        "POST /api/rights/pending/{subject}/ignore [reader > admin]",
        "POST /api/runs [reader > designer]",
        "POST /api/runs/cancel [reader > designer]",
        "POST /service/runs [launcher]",
        "POST /service/runs/{id}/cancel [launcher]",
        ClientRoute("POST", $"{WireRoutes.PresenceSegment}/{{connectionId}}"),
        ClientRoute("POST", $"{WireRoutes.RepliesSegment}/{{requestId:guid}}"),
        ClientRoute("POST", WireRoutes.TransfersSegment),
        ClientRoute("POST", $"{WireRoutes.TransfersSegment}/{{transferId}}/{WireRoutes.HeartbeatSegment}"),
        ClientRoute("POST", $"{WireRoutes.TransfersSegment}/{{transferId}}/{WireRoutes.PingSegment}"),
        ProbeRoute("POST"),
        StreamRoute("POST", WireRoutes.AbortSegment),
        StreamRoute("POST", "send"),
        "PUT /api/library/{id} [reader > designer]",
        "PUT /api/library/{id}/bindings [reader > designer]",
        "PUT /api/library/{id}/cursors/{alias} [reader > designer]",
        "PUT /api/rights/identities/{id} [reader > admin]",
        "PUT /api/rights/matrix [reader > admin]",
        ClientRoute("PUT", WireRoutes.TokenSegment),
    ];

    /// <summary>The write-transport probe's route, which answers outside any transfer: <c>GET</c> opens its WebSocket, <c>POST</c> is the segment fallback.</summary>
    private static string ProbeRoute(string method) =>
        $"{method} {DataPlaneRoutes.Prefix}{WireRoutes.StreamBase}/{WireRoutes.ProbeSegment}/{WireRoutes.SendSegment} [default]";

    [Fact]
    public void The_Routes_Are_The_Ones_Listed_With_The_Authorization_Of_Each()
    {
        using var host = new CoordinatorHost();
        Assert.Equal(Expected.Order(StringComparer.Ordinal), TableOf(host));
    }

    /// <summary>
    /// <c>/api</c> is the people's alone: every route of TransportR's hub, control channel and streams, is mapped under the data
    /// plane's prefix, so a proxy can keep <c>/api</c> internal and no route of the coordinator can collide with one of the hub.
    /// </summary>
    [Fact]
    public void Every_Route_Of_TransportR_Is_Under_The_Data_Plane_Prefix_And_None_Under_Api()
    {
        using var host = new CoordinatorHost();
        var hub = TableOf(host).Select(line => line.Split(' ')[1])
            .Where(pattern => pattern.Contains(WireRoutes.ClientBase) || pattern.Contains(WireRoutes.StreamBase))
            .ToList();
        Assert.NotEmpty(hub);
        Assert.All(hub, pattern => Assert.StartsWith(DataPlaneRoutes.Prefix + "/", pattern));
    }

    private static readonly string[] BenchRoutes = ["/api/pipelines", "/api/plan", "/api/deploy", "/api/fragments/{name}/kill"];

    /// <summary>
    /// The bench's routes (the scenario catalog, planning by hand, fault injection) are the lab's own host's, never the product's:
    /// no setting of the product maps them, <c>Coordinator:LabMode</c> included.
    /// </summary>
    [Fact]
    public void The_Product_Maps_None_Of_The_Benchs_Routes_Whatever_Its_Settings()
    {
        using var host = new CoordinatorHost(settings: new Dictionary<string, string> { ["LabMode"] = "true", ["Scenarios"] = "." });
        Assert.Empty(TableOf(host).Select(line => line.Split(' ')[1]).Intersect(BenchRoutes));
    }

    private static readonly string[] KeyIssuerOnly = [
        "GET /.well-known/jwks.json [none]",
        "GET /.well-known/openid-configuration [none]",
        "GET /account/login/idp [none]",
        "POST /account/login [none]",
        "POST /connect/token [none]",
    ];

    [Fact]
    public void The_Key_Issuer_Adds_Its_Routes_And_The_Sign_In_With_A_Key_And_Nothing_Else()
    {
        using var host = new CoordinatorHost(publicUrl: "https://coordinator.test");
        Assert.Equal(Expected.Concat(KeyIssuerOnly).Order(StringComparer.Ordinal), TableOf(host));
    }

    /// <summary>
    /// A request that changes something carries the CSRF header, whoever sends it: an admin's bearer with a body that binds
    /// is still refused without it, on every such route of <c>/api</c>.
    /// </summary>
    [Fact]
    public async Task Every_Route_That_Changes_Something_Refuses_A_Request_Without_The_Csrf_Header()
    {
        using var host = new CoordinatorHost();
        var routes = TableOf(host)
            .Select(line => Regex.Match(line, @"^(?<methods>\S+) (?<pattern>/api/\S*) "))
            .Where(m => m.Success && !m.Groups["methods"].Value.Split('+').All(x => x is "GET" or "HEAD"))
            .ToList();
        Assert.NotEmpty(routes);
        var client = host.Bearer(CoordinatorHost.Person(CoordinatorHost.Admin));

        foreach (var route in routes)
            foreach (var method in route.Groups["methods"].Value.Split('+').Where(x => x is not ("GET" or "HEAD")))
            {
                var path = Regex.Replace(route.Groups["pattern"].Value, @"\{[^}]+\}", "x");
                using var request = new HttpRequestMessage(new HttpMethod(method), path);
                if (method is "POST" or "PUT") request.Content = JsonContent.Create(new { });
                using var response = await client.SendAsync(request, Ct);
                Assert.True(response.StatusCode == HttpStatusCode.Forbidden, $"{method} {path} answered {(int)response.StatusCode}, not 403");
                Assert.Contains(TrustedIdp.CsrfHeader, await response.Content.ReadAsStringAsync(Ct));
            }
    }
}
