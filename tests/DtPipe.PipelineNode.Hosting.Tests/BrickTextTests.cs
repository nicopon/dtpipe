using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// A brick's text leaves its node only when the host's own configuration says so: then the host names the capability and sends
/// the text its announced version is the hash of, read back to the same version whatever the emitter quoted or folded.
/// </summary>
public sealed class BrickTextTests
{
    // A literal block, a variable, a parameter with an enum and scalars that would read as a boolean or a number unquoted.
    private const string Orders = """
        input: "pg:Host=db;Password=${{PG_PASSWORD}}"
        provider-options:
          pg-reader:
            query: |
              SELECT *
              FROM orders
              WHERE region = '${{param://region}}'
        parameters:
          region: { type: enum, values: ["yes", "007", EU], default: "007" }
        """;

    [Fact]
    public async Task A_Host_Whose_Configuration_Enables_It_Names_The_Capability_And_Sends_The_Text_Its_Version_Is_The_Hash_Of()
    {
        var options = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["DtPipeNode:ServeBrickText"] = "true" })
            .Build().GetSection("DtPipeNode").Get<DtPipeNodeOptions>()!;
        Assert.Contains(NodeAnnouncement.BrickTexts, NodeAgent.CapabilitiesOf(options, rawFragments: false));
        Assert.DoesNotContain(NodeAnnouncement.BrickTexts, NodeAgent.CapabilitiesOf(new DtPipeNodeOptions(), rawFragments: false));

        var host = new BrickHost("n1", [new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(Orders))],
            new DtPipeCommand("dtpipe", Path.GetTempPath(), new Dictionary<string, string>()), NullLogger.Instance, options.ServeBrickText);
        await host.InspectAsync(TestContext.Current.CancellationToken);

        var sent = host.TextOf("orders");

        Assert.Null(sent.Error);
        Assert.Contains("${{PG_PASSWORD}}", sent.Text, StringComparison.Ordinal);
        Assert.Equal(Assert.Single(host.Bricks).Version, BrickRules.VersionOf(BrickKind.Source, JobYaml.ParseBranch(sent.Text!)));
        var unknown = host.TextOf("ghost");
        Assert.Null(unknown.Text);
        Assert.Contains("n1", unknown.Error, StringComparison.Ordinal);
    }
}
