using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Runs;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

public sealed class RunDispatchTests
{
    private static IReadOnlySet<string> Nodes(params string[] nodes) => nodes.ToHashSet(StringComparer.Ordinal);

    private static RunDispatch.ResourceClaim Sent(params string[] nodes) =>
        new("", Nodes(nodes), new HashSet<string>(StringComparer.Ordinal));

    private static RunDispatch.WaitingClaim Run(string id, params string[] nodes) =>
        new(id, new RunDispatch.ResourceClaim(id, Nodes(nodes), new HashSet<string>(StringComparer.Ordinal)));

    [Fact]
    public void Runs_on_disjoint_data_nodes_all_start()
    {
        var start = RunDispatch.Startable([Sent("node-1")], [Run("r2", "node-2"), Run("r3", "node-3", "node-4")]);

        Assert.Equal(["r2", "r3"], start);
    }

    [Fact]
    public void A_run_waits_while_a_run_sent_uses_one_of_its_data_nodes()
    {
        var start = RunDispatch.Startable([Sent("node-1", "node-4")], [Run("r2", "node-2", "node-4")]);

        Assert.Empty(start);
    }

    [Fact]
    public void Two_waiting_runs_sharing_a_node_start_one_at_a_time_oldest_first()
    {
        var start = RunDispatch.Startable([], [Run("r1", "node-4"), Run("r2", "node-4")]);

        Assert.Equal(["r1"], start);
    }

    /// <summary>r2 is free now but waits behind r1, which needs node-2 too: a younger run never overtakes on a shared node.</summary>
    [Fact]
    public void An_older_waiting_run_holds_its_nodes_against_younger_ones()
    {
        var start = RunDispatch.Startable([Sent("node-1")], [Run("r1", "node-1", "node-2"), Run("r2", "node-2"), Run("r3", "node-3")]);

        Assert.Equal(["r3"], start);
    }

    [Fact]
    public void A_runner_is_never_a_data_node()
    {
        var roles = new Dictionary<string, NodeRole> { ["node-1"] = NodeRole.Data, ["node-2"] = NodeRole.Data, ["runner-1"] = NodeRole.Runner };
        var first = RunDispatch.DataNodes(Plan("node-1", "runner-1"), roles);
        var second = RunDispatch.DataNodes(Plan("node-2", "runner-1"), roles);

        Assert.Equal(Nodes("node-1"), first);
        Assert.Equal(["r2"], RunDispatch.Startable(
            [new RunDispatch.ResourceClaim("p1", first, new HashSet<string>(StringComparer.Ordinal))],
            [new RunDispatch.WaitingClaim("r2", new RunDispatch.ResourceClaim("p2", second, new HashSet<string>(StringComparer.Ordinal)))]));
    }

    [Fact]
    public void A_node_the_inventory_does_not_know_counts_as_a_data_node()
    {
        var roles = new Dictionary<string, NodeRole> { ["node-1"] = NodeRole.Data };

        Assert.Equal(Nodes("node-1", "runner-1"), RunDispatch.DataNodes(Plan("node-1", "runner-1"), roles));
    }

    /// <summary>An armed deployment holds the nodes its bindings name, before any plan exists, and a runner among them never counts.</summary>
    [Fact]
    public void The_Nodes_A_Run_Holds_Are_Read_From_The_Nodes_Its_Bindings_Name()
    {
        var roles = new Dictionary<string, NodeRole> { ["node-1"] = NodeRole.Data, ["runner-1"] = NodeRole.Runner };

        var held = RunDispatch.DataNodes(["node-1", "node-1", "runner-1", "node-9"], roles);

        Assert.Equal(Nodes("node-1", "node-9"), held);
        Assert.Empty(RunDispatch.Startable([new RunDispatch.ResourceClaim("p1", held, new HashSet<string>(StringComparer.Ordinal))], [Run("r2", "node-9")]));
        Assert.Equal(["r2"], RunDispatch.Startable([new RunDispatch.ResourceClaim("p1", held, new HashSet<string>(StringComparer.Ordinal))], [Run("r2", "node-2")]));
    }

    /// <summary>The plan computed after the run was sent must stay inside what the run holds: another data node is refused, closed by default.</summary>
    [Fact]
    public void A_Plan_Whose_Data_Nodes_Leave_The_Held_Set_Is_Unheld()
    {
        var roles = new Dictionary<string, NodeRole> { ["node-1"] = NodeRole.Data, ["node-2"] = NodeRole.Data, ["runner-1"] = NodeRole.Runner };

        Assert.Empty(RunDispatch.Unheld(Plan("node-1", "runner-1"), Nodes("node-1"), roles));
        Assert.Equal(["node-2"], RunDispatch.Unheld(Plan("node-1", "node-2", "runner-1"), Nodes("node-1"), roles));
        Assert.Equal(["node-3"], RunDispatch.Unheld(Plan("node-3"), Nodes("node-1"), roles));
    }

    private static RunDispatch.WaitingClaim Claim(string runId, string pipelineId, string[] nodes, params string[] exclusive) =>
        new(runId, new RunDispatch.ResourceClaim(pipelineId, Nodes(nodes), Nodes(exclusive)));

    [Fact]
    public void Distinct_Pipelines_With_Disjoint_Sinks_Share_A_Data_Node_Up_To_MaxPerDataNode()
    {
        var waiting = new[]
        {
            Claim("r1", "p1", ["db", "file"], "file/s1"),
            Claim("r2", "p2", ["db", "file"], "file/s2"),
            Claim("r3", "p3", ["db", "file"], "file/s3"),
        };

        var started = RunDispatch.Startable([], waiting, maxPerDataNode: 2);

        Assert.Equal(["r1", "r2"], started);
    }

    [Fact]
    public void Runs_Of_The_Same_Pipeline_Stay_Serialized_Even_With_Higher_MaxPerDataNode()
    {
        var sent = new[] { new RunDispatch.ResourceClaim("p1", Nodes("file"), Nodes("file/s1")) };
        var waiting = new[]
        {
            Claim("r2", "p1", ["file"], "file/s1"),
            Claim("r3", "p2", ["file"], "file/s2"),
        };

        var started = RunDispatch.Startable(sent, waiting, maxPerDataNode: 4);

        Assert.Equal(["r3"], started);
    }

    [Fact]
    public void Distinct_Pipelines_Writing_To_The_Same_Sink_Brick_Stay_Serialized()
    {
        var sent = new[] { new RunDispatch.ResourceClaim("p1", Nodes("db"), Nodes("db/target")) };
        var waiting = new[]
        {
            Claim("r2", "p2", ["db"], "db/target"),
            Claim("r3", "p3", ["db"], "db/other"),
        };

        var started = RunDispatch.Startable(sent, waiting, maxPerDataNode: 4);

        Assert.Equal(["r3"], started);
    }

    [Fact]
    public void Older_Waiting_Run_Blocked_On_Node_Capacity_Prevents_Starvation_By_Younger_Run()
    {
        var sent = new[] { new RunDispatch.ResourceClaim("p1", Nodes("n1"), Nodes("n1/s1")) };
        var waiting = new[]
        {
            Claim("r2", "p2", ["n1", "n2"], "n2/s2"),
            Claim("r3", "p3", ["n2"], "n2/s3"),
            Claim("r4", "p4", ["n3"], "n3/s4"),
        };

        var started = RunDispatch.Startable(sent, waiting, maxPerDataNode: 1);

        Assert.Equal(["r4"], started);
    }

    [Fact]
    public void Sent_Exclusive_Node_Blocks_Disjoint_Brick_Runs_Even_With_Higher_MaxPerDataNode()
    {
        var sent = new[] { new RunDispatch.ResourceClaim("p1", Nodes("n1"), new HashSet<string>(), Nodes("n1")) };
        var waiting = new[]
        {
            Claim("r2", "p2", ["n1"], "n1/s2"),
            Claim("r3", "p3", ["n2"], "n2/s3"),
        };

        var started = RunDispatch.Startable(sent, waiting, maxPerDataNode: 4);

        Assert.Equal(["r3"], started);
    }

    [Fact]
    public void Waiting_Exclusive_Node_Waits_For_Active_Run_And_Prevents_Starvation_By_Younger_Run()
    {
        var sent = new[] { new RunDispatch.ResourceClaim("p1", Nodes("n1"), Nodes("n1/s1")) };
        var waiting = new[]
        {
            new RunDispatch.WaitingClaim("r2", new RunDispatch.ResourceClaim("p2", Nodes("n1"), new HashSet<string>(), Nodes("n1"))),
            Claim("r3", "p3", ["n1"], "n1/s3"),
            Claim("r4", "p4", ["n2"], "n2/s4"),
        };

        var started = RunDispatch.Startable(sent, waiting, maxPerDataNode: 4);

        Assert.Equal(["r4"], started);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("65")]
    public void MaxPerDataNode_Outside_Range_Is_Refused_At_Configuration_Load(string raw)
    {
        var config = new Microsoft.Extensions.Configuration.ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Coordinator:PublicUrl"] = "https://coord.example",
                ["Coordinator:Bootstrap:AdminKey"] = "dtp_admin_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                ["Coordinator:Runs:MaxPerDataNode"] = raw,
            })
            .Build();

        Assert.Throws<InvalidOperationException>(() => CoordinatorServerOptions.FromConfiguration(config));
    }

    private static DistributionPlan Plan(params string[] nodes) => new(
        "1", "p", [],
        nodes.Select(n => new PlannedFragment($"p@{n}", n, [], "", "v", [], [], FragmentForm.Bricks)).ToList(),
        [], [], [], null);
}
