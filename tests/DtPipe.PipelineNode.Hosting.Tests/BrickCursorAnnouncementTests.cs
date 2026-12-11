using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// What a node announces of a brick's cursor: the column a sink keeps and the default a source reads, from the one rule of
/// <see cref="BrickRules.CursorOf"/>, and nothing for a brick that does neither.
/// </summary>
public sealed class BrickCursorAnnouncementTests
{
    private const string Keeping = """{"output":"sqlite:out.db","cursor":"updated_at"}""";
    private const string Reading = """{"input":"sqlite:in.db","provider-options":{"sqlite-reader":{"query":"SELECT * FROM t WHERE id > ${{cursor://|7}}"}}}""";
    private const string Plain = """{"input":"csv:orders.csv"}""";

    [Fact]
    public async Task A_node_announces_the_column_a_sink_keeps_and_the_default_a_source_reads_and_names_the_capability()
    {
        BrickDeclaration Declare(string id, BrickKind kind, string branch) => new(id, kind, id, null, JobYaml.ParseBranch(branch));
        var host = new BrickHost("n1",
            [Declare("keeper", BrickKind.Sink, Keeping), Declare("reader", BrickKind.Source, Reading), Declare("plain", BrickKind.Source, Plain)],
            new DtPipeCommand("dtpipe", Path.GetTempPath(), new Dictionary<string, string>()), NullLogger.Instance);

        await host.InspectAsync(TestContext.Current.CancellationToken);

        var announced = host.Bricks.ToDictionary(b => b.Id);
        Assert.Equal(new BrickCursor(CursorRoles.Keeps, Column: "updated_at"), announced["keeper"].CursorUse);
        Assert.Equal(new BrickCursor(CursorRoles.Reads, Default: "7"), announced["reader"].CursorUse);
        Assert.Null(announced["plain"].CursorUse);
        // The version is the text's alone: the cursor is read from the text, never added to it.
        Assert.Equal(BrickRules.VersionOf(BrickKind.Sink, JobYaml.ParseBranch(Keeping)), announced["keeper"].Version);
        Assert.True(new NodeAnnouncement("n1", "", [], NodeRole.Data, host.Bricks, Capabilities: [NodeAnnouncement.BrickCursors]).Offers(NodeAnnouncement.BrickCursors));
    }
}
