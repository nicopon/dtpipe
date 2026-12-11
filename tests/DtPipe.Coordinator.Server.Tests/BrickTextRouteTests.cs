using System.Net;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Jobs.Coordinator;
using DtPipe.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// A brick's text is read from its node on a designer's request, and only from a node whose host enables it: a reader is refused,
/// and a node whose replica does not name the capability is refused by its name without being asked.
/// </summary>
public sealed class BrickTextRouteTests : IDisposable
{
    private readonly CoordinatorHost _host = new();

    public void Dispose() => _host.Dispose();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private HttpClient As(string email)
    {
        var client = _host.Bearer(CoordinatorHost.Person(email));
        client.DefaultRequestHeaders.Add(CoordinatorApi.CsrfHeader, "1");
        return client;
    }

    [Fact]
    public async Task The_Text_Of_A_Brick_Is_A_Designers_And_A_Node_That_Does_Not_Send_It_Is_Refused_By_Its_Name()
    {
        // An online replica with no capability to send a text: a connection id no hub holds, so a request sent to it would fail otherwise.
        var announcement = new NodeAnnouncement("n1", "", [], NodeRole.Data,
            [TestBricks.Announced("orders", BrickKind.Source, """{"input": "csv:orders.csv"}""", "Orders")], DtpipeVersion: "9.9.9");
        _host.Services.GetRequiredService<ReplicaRegistry>().Announce("c1", "n1", announcement, ["g"], () => { });
        _host.Services.GetRequiredService<NodeInventory>().Announced("n1", "n1", announcement, ["g"]);
        var rights = _host.Services.GetRequiredService<RightsStore>();
        if (rights.Find("n1") is null) rights.AddIdentity(new Identity("n1", "n1", "", ["g"]));

        using (var reader = await As(CoordinatorHost.Reader).GetAsync("/api/bricks/n1/orders/text", Ct))
            Assert.Equal(HttpStatusCode.Forbidden, reader.StatusCode);
        using var refused = await As(CoordinatorHost.Designer).GetAsync("/api/bricks/n1/orders/text", Ct);
        var said = await refused.Content.ReadAsStringAsync(Ct);

        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
        Assert.Contains("n1 does not send the text of its bricks", said, StringComparison.Ordinal);
        Assert.Contains("ServeBrickText", said, StringComparison.Ordinal);
    }
}
