using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Tests.Infrastructure;
using DtPipe.Jobs;
using DtPipe.PipelineNode.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Tests;

/// <summary>
/// The values of a run's parameters at the node: judged against the declarations of the bricks the job was composed from, given to a
/// data node's child alone and held by no process but that child, and never given to a runner. A recording script stands in for dtpipe.
/// </summary>
public class ParameterLaunchTests : IDisposable
{
    private const string Brick = "input: sqlite:db_${{param://region}}.db\nparameters:\n  region: { type: enum, values: [EU, US], default: EU }\n";

    private static readonly FragmentUnit[] Units = [new("src", FragmentUnitKind.SourceSend, "src")];

    private readonly DirectoryInfo _dir = Directory.CreateTempSubdirectory("dtpipe-parameter-launch-");

    public void Dispose() => _dir.Delete(recursive: true);

    private static FragmentSpec Bricks()
    {
        var branch = JobYaml.ParseBranch(Brick);
        return new FragmentSpec(
            "p@d", FragmentJob.VersionOf(Units, (id, kind) => id == "src" ? BrickRules.VersionOf(kind, branch) : null),
            [new FragmentEdge("src", FragmentEdgeDirection.Outbound)], Units);
    }

    private async Task<(string Script, string Record)> RecordingScriptAsync()
    {
        var record = Path.Combine(_dir.FullName, "record.txt");
        var script = Path.Combine(_dir.FullName, "fake-dtpipe.sh");
        await File.WriteAllTextAsync(script, $"#!/bin/sh\necho \"PARAMS=$DTPIPE_PARAMETERS\" >> '{record}'\necho DONE= >> '{record}'\n", TestContext.Current.CancellationToken);
        // The tests that use the script return early on Windows; the guard tells the platform analyzer so.
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(script, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return (script, record);
    }

    private ReplicaRuns Runs(CoordinatorTestHost host, PipelineNode node, string script, bool runner) => new(
        host.CreateNodeChannel(), node, "d", script, new Dictionary<string, string>(), _dir.FullName,
        spec => FragmentIntake.JobOf(
            spec, runner ? FragmentPolicy.AnyFragment : FragmentPolicy.Bricks, null,
            (id, kind) => id == "src" && kind == BrickKind.Source ? JobYaml.ParseBranch(Brick) : null,
            (id, kind) => id == "src" && kind == BrickKind.Source ? BrickRules.VersionOf(kind, JobYaml.ParseBranch(Brick)) : null, []),
        (_, _) => NullLogger.Instance, NullLogger.Instance, TimeSpan.FromMinutes(5), edgesOnly: runner);

    [Fact]
    public async Task A_Data_Nodes_Child_Receives_The_Values_The_Nodes_Own_Process_Never_Holds_And_A_Value_Its_Bricks_Refuse_Starts_Nothing()
    {
        if (OperatingSystem.IsWindows()) return;
        var (script, record) = await RecordingScriptAsync();
        await using var host = await CoordinatorTestHost.StartAsync(o => o.Groups["test"] = new TransportR.Hub.GroupAccess { CanSendTo = ["test"] });
        await using var node = await PipelineNode.ConnectAsync(new NodeClientOptions { HubUrl = host.HubUrl }, ct: TestContext.Current.CancellationToken);
        await using var runs = Runs(host, node, script, runner: false);

        var outside = await runs.LaunchAsync(new LaunchRequest("r1", Bricks(), "t1", Parameters: new Dictionary<string, string> { ["region"] = "APAC" }));
        var unknown = await runs.LaunchAsync(new LaunchRequest("r2", Bricks(), "t2", Parameters: new Dictionary<string, string> { ["bogus"] = "x" }));
        Assert.False(outside.Started);
        Assert.Contains("region", outside.Refusal);
        Assert.False(unknown.Started);
        Assert.Contains("bogus", unknown.Refusal);
        Assert.False(File.Exists(record));
        Assert.Equal(0, runs.Count);

        var started = await runs.LaunchAsync(new LaunchRequest("r3", Bricks(), "t3", Parameters: new Dictionary<string, string> { ["region"] = "US" }));
        Assert.True(started.Started, started.Refusal);
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < deadline && !(File.Exists(record) && File.ReadAllText(record).Contains("DONE=")))
            await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.Equal("""PARAMS={"region":"US"}""", File.ReadAllLines(record)[0]);
        Assert.Null(Environment.GetEnvironmentVariable(ParameterValues.Variable));
    }

    [Fact]
    public async Task A_Runner_Is_Given_No_Value_And_Its_Child_Is_Not_Started()
    {
        if (OperatingSystem.IsWindows()) return;
        var (script, record) = await RecordingScriptAsync();
        await using var host = await CoordinatorTestHost.StartAsync(o => o.Groups["test"] = new TransportR.Hub.GroupAccess { CanSendTo = ["test"] });
        await using var node = await PipelineNode.ConnectAsync(new NodeClientOptions { HubUrl = host.HubUrl }, ct: TestContext.Current.CancellationToken);
        await using var runs = Runs(host, node, script, runner: true);
        const string job = "a:\n  input: arrow:-\nj:\n  from: a\nj__to__n:\n  from: j\n  output: arrow:-\n";
        var edges = new[] { new FragmentEdge("a", FragmentEdgeDirection.Inbound), new FragmentEdge("j__to__n", FragmentEdgeDirection.Outbound) };

        var result = await runs.LaunchAsync(new LaunchRequest(
            "r1", new FragmentSpec("p@runner", FragmentJob.VersionOf(job), edges, Yaml: job), "t1", Parameters: new Dictionary<string, string> { ["region"] = "US" }));

        Assert.False(result.Started);
        Assert.Contains("no parameter value", result.Refusal);
        Assert.False(File.Exists(record));
        Assert.Equal(0, runs.Count);
    }
}
