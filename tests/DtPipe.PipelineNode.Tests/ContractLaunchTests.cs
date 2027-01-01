using DtPipe.Coordinator;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Tests.Infrastructure;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using DtPipe.PipelineNode.Hosting;
using DtPipe.PipelineNode.Tests.Infrastructure;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Tests;

/// <summary>
/// The contract a run hands a data node for a source brick, from the coordinator to the real binary and back: the child holds its source
/// to it, and what it refuses is the named cause of the run, column by column. Its reads give each child a bound, so it runs with the
/// classes that time theirs.
/// </summary>
[Collection(ChildExitTimingCollection.Name)]
public sealed class ContractLaunchTests : IDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);
    private static readonly FragmentUnit[] Units = [new("orders", FragmentUnitKind.Source, "orders"), new("copy", FragmentUnitKind.Sink, "copy", From: "orders")];

    private readonly string _dir = Directory.CreateTempSubdirectory("contract-launch-").FullName;

    private string Table => Path.Combine(_dir, "orders.parquet");
    private string Copy => Path.Combine(_dir, "copy.csv");

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_Source_That_Lost_A_Column_Since_It_Was_Observed_Is_The_Named_Cause_Of_The_Run_Of_A_Replica_That_Takes_Contracts(bool takesContracts)
    {
        WriteTable("id,city\n1,Paris\n");
        var command = new DtPipeCommand(DtPipeExecutableLocator.Path, _dir, new Dictionary<string, string>());
        var bricks = new BrickHost("n1",
            [
                new BrickDeclaration("orders", BrickKind.Source, "orders", null, JobYaml.ParseBranch($"input: parquet:{Table}")),
                new BrickDeclaration("copy", BrickKind.Sink, "copy", null, JobYaml.ParseBranch($"output: csv:{Copy}")),
            ],
            command, NullLogger.Instance);
        await bricks.InspectAsync(TestContext.Current.CancellationToken);
        var contract = (await bricks.ObserveAsync("orders")).Contract;
        Assert.NotNull(contract);

        await using var host = await CoordinatorTestHost.StartAsync(o => o.Groups["test"] = new TransportR.Hub.GroupAccess { CanSendTo = ["test"] });
        await using var client = await PipelineNode.ConnectAsync(new NodeClientOptions { HubUrl = host.HubUrl }, ct: TestContext.Current.CancellationToken);
        await using var channel = host.CreateNodeChannel();
        await using var runs = new ReplicaRuns(
            channel, client, "n1", DtPipeExecutableLocator.Path, new Dictionary<string, string>(), Path.Combine(_dir, "runs"),
            spec => FragmentIntake.JobOf(spec, FragmentPolicy.Bricks, null, bricks.DeclaredBranch, bricks.DeclaredVersion, bricks.Forms),
            (_, _) => NullLogger.Instance, NullLogger.Instance, TimeSpan.FromMinutes(5), launchContracts: takesContracts);
        runs.Bind();
        await channel.StartAsync(TestContext.Current.CancellationToken);
        await channel.InvokeAsync(NodeChannel.Announce, new NodeAnnouncement(
            "n1", "", [], NodeRole.Data, bricks.Bricks, NodeAgent.CapabilitiesOf(new DtPipeNodeOptions(), rawFragments: false, launchContracts: takesContracts),
            InstanceId: Guid.NewGuid(), DataPlaneClientId: client.ClientId), TestContext.Current.CancellationToken);
        var orchestrator = host.Host.Services.GetRequiredService<IRunOrchestrator>();
        Task<RunResult> RunAsync(string id) => orchestrator.RunAsync(new RunSpec(id,
            [
                new RunFragment(new FragmentSpec("p@n1", FragmentJob.VersionOf(Units, bricks.DeclaredVersion), [], Units), "n1",
                    Contracts: new Dictionary<string, ContractLaunch> { ["orders"] = new(contract, ContractRules.Same) }),
            ], []), TestContext.Current.CancellationToken).WaitAsync(Bound, TestContext.Current.CancellationToken);

        Assert.Equal(RunOutcome.Succeeded, (await RunAsync("as-observed")).Outcome);
        File.Delete(Copy);
        WriteTable("id\n1\n");
        var result = await RunAsync("drifted");

        if (!takesContracts)
        {
            Assert.Equal(RunOutcome.Succeeded, result.Outcome);
            Assert.StartsWith("id", await File.ReadAllTextAsync(Copy, TestContext.Current.CancellationToken));
            return;
        }
        Assert.Equal((RunOutcome.Failed, "p@n1", CauseKinds.ContractDrift), (result.Outcome, result.Cause, result.CauseKind));
        var refusal = result.Reports["p@n1"].SchemaRefusal!;
        Assert.Equal(("orders", ContractRules.Same), (refusal.Brick, refusal.Rule));
        Assert.Equal("city", Assert.Single(refusal.Differences).Column);
        Assert.False(File.Exists(Copy), "the target was touched");
        Assert.Empty(Directory.EnumerateFileSystemEntries(Path.Combine(_dir, "runs")));
    }

    private void WriteTable(string csv)
    {
        var text = Path.Combine(_dir, "orders.csv");
        File.WriteAllText(text, csv);
        File.Delete(Table);
        DtPipeCli.Run("--input", "csv:" + text, "--output", "parquet:" + Table, "--no-stats");
    }
}
