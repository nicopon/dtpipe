using System.Runtime.Versioning;
using DtPipe.Coordinator;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Tests;

/// <summary>
/// How a child ends once its run has failed elsewhere: one whose input is cut ends by itself however slow it is, and one that has to be
/// killed is not reported as if something else had killed it. A script stands in for dtpipe.
/// </summary>
[Collection(ChildExitTimingCollection.Name)]
public sealed class ChildGracePeriodTests : IDisposable
{
    private readonly DirectoryInfo _dir = Directory.CreateTempSubdirectory("dtpipe-child-grace-");

    public void Dispose() => _dir.Delete(recursive: true);

    /// <summary>The code reported for a child that runs <paramref name="script"/> when a peer's failure ends its run.</summary>
    [UnsupportedOSPlatform("windows")]
    private async Task<FragmentOutcome> EndAsync(string script, EdgeDirection direction)
    {
        var path = Path.Combine(_dir.FullName, "fake-dtpipe.sh");
        await File.WriteAllTextAsync(path, $"#!/bin/sh\n{script}\n", TestContext.Current.CancellationToken);
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        await using var run = new FragmentRun(new FragmentLaunch
        {
            DtPipeExecutable = path,
            FragmentJobPath = Path.Combine(_dir.FullName, "job.yaml"),
            Edges = [new EdgeBinding("edge", direction)],
        }, NullLogger.Instance);
        run.Launch();

        run.Fault(FaultOrigin.Remote, "the transfer was torn down");
        return await run.CompleteAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
    }

    /// <summary>A container with a fraction of a CPU takes seconds to end a child: its own code says it was let to.</summary>
    [Fact]
    public async Task A_Child_Whose_Input_Is_Cut_Ends_By_Itself_However_Slow_It_Is()
    {
        if (OperatingSystem.IsWindows()) return;

        var outcome = await EndAsync("cat > /dev/null\nsleep 5\nexit 7", EdgeDirection.Inbound);

        Assert.Equal((7, FaultOrigin.Remote), (outcome.ExitCode, outcome.Origin));
    }

    /// <summary>Nothing reaches a child that only writes and has nothing to write: it is killed, which is the node's doing and no signal to report.</summary>
    [Fact]
    public async Task A_Child_The_Node_Kills_Is_Reported_As_A_Failure_And_Not_As_A_Signal()
    {
        if (OperatingSystem.IsWindows()) return;

        var outcome = await EndAsync("exec sleep 60", EdgeDirection.Outbound);

        Assert.Equal((1, FaultOrigin.Remote, "the transfer was torn down"), (outcome.ExitCode, outcome.Origin, outcome.FirstFault));
    }

    /// <summary>The coordinator takes a fragment that reports later than this for a silent one, and names it as the cause.</summary>
    [Fact]
    public void The_Longest_Grace_Period_Ends_Before_The_Coordinator_Stops_Waiting() =>
        Assert.True(TimeSpan.FromMilliseconds(FragmentRun.InboundGracePeriodMs) < new RunOrchestratorOptions().ExitTimeout / 1.5);
}
