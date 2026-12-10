using DtPipe.Coordinator.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

public sealed class NodeLogForwarderTests
{
    [Fact]
    public void A_Forwarded_Line_Names_The_Category_Of_The_Logger_That_Wrote_It()
    {
        var forwarder = new NodeLogForwarder();
        var factory = forwarder.For(NullLoggerFactory.Instance, "n", fragment: null, runId: null);

        factory.CreateLogger("TransportR.Client.Session").LogWarning("session lost");
        factory.CreateLogger("DtPipe.Other").LogInformation("hello");

        Assert.True(forwarder.Reader.TryRead(out var transport));
        Assert.Equal(("Warning", "TransportR.Client.Session"), (transport!.Level, transport.Category));
        Assert.True(LogCategories.IsTransport(transport.Category));
        Assert.True(forwarder.Reader.TryRead(out var other));
        Assert.Equal("DtPipe.Other", other!.Category);
        Assert.False(LogCategories.IsTransport(other.Category));
    }

    [Fact]
    public void The_Transport_Channel_Says_When_The_Hub_Stream_Is_Back_The_Rest_Of_The_Transport_Only_Warns()
    {
        var forwarder = new NodeLogForwarder();
        var factory = forwarder.For(NullLoggerFactory.Instance, "n", fragment: null, runId: null);

        factory.CreateLogger(LogCategories.TransportChannel).LogInformation("back");
        factory.CreateLogger("TransportR.Client.Session").LogInformation("chatter");

        Assert.True(forwarder.Reader.TryRead(out var line));
        Assert.Equal("back", line!.Message);
        Assert.False(forwarder.Reader.TryRead(out _));
    }

    [Fact]
    public void The_Transport_Channel_Category_Is_The_Name_Of_A_Type_Of_The_Client_Library()
    {
        var client = typeof(TransportR.Client.TransportRClientBuilder<>).Assembly;

        Assert.NotNull(client.GetType(LogCategories.TransportChannel));
    }
}
