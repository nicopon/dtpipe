using System.Runtime.Versioning;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// A host serves at most <c>MaxBrickReads</c> brick reads at once: one beyond waits for a place within the bound its arrival
/// started, and one still without a place at that bound is refused by this node's name. A host that is stopping answers none, and neither
/// does a read whose dtpipe was told to stop.
/// </summary>
public sealed class BrickReadLimitTests : IDisposable
{
    private const string Orders = """{"input":"csv:orders.csv"}""";
    private readonly string _dir = Directory.CreateTempSubdirectory("brick-read-limit-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    // A dtpipe that notes when each child starts and ends, and sleeps in between.
    [UnsupportedOSPlatform("windows")]
    private DtPipeCommand Binary(int sleepSeconds)
    {
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, $$"""
            #!/bin/sh
            here="$(dirname "$0")"
            echo start >> "$here/calls.log"
            sleep {{sleepSeconds}}
            echo end >> "$here/calls.log"
            printf 'ARROW-BYTES'
            """);
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return new DtPipeCommand(path, _dir, new Dictionary<string, string>());
    }

    [UnsupportedOSPlatform("windows")]
    private async Task<BrickHost> HostAsync(int sleepSeconds, TimeSpan? readBound)
    {
        var brick = new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(Orders));
        var host = new BrickHost("n1", [brick], Binary(sleepSeconds), NullLogger.Instance, maxReads: 1, readBound: readBound);
        await host.InspectAsync(TestContext.Current.CancellationToken);
        return host;
    }

    [Fact]
    public async Task Reads_Beyond_MaxBrickReads_Wait_For_A_Place_And_One_Past_Its_Bound_Is_Refused_By_Name()
    {
        if (OperatingSystem.IsWindows()) return;

        var host = await HostAsync(sleepSeconds: 1, readBound: null);
        var both = await Task.WhenAll(host.SampleAsync("orders", 1), host.SampleAsync("orders", 1));

        Assert.All(both, sample => Assert.Null(sample.Error));
        // One child at a time: the second starts after the first has ended.
        Assert.Equal(["start", "end", "start", "end"], File.ReadAllLines(Path.Combine(_dir, "calls.log")));

        // A read that finds no place before its bound is refused, and the message names the setting.
        var slow = await HostAsync(sleepSeconds: 3, readBound: TimeSpan.FromSeconds(1.5));
        var first = slow.SampleAsync("orders", 1);
        await Task.Delay(300, TestContext.Current.CancellationToken);
        var refused = await slow.SampleAsync("orders", 1);

        Assert.Null(refused.Arrow);
        Assert.Contains("MaxBrickReads", refused.Error);
        Assert.NotNull((await first).Error);
    }

    [Fact]
    public async Task An_Observation_That_Time_Ended_Says_So_Running_Or_Waiting_For_Its_Place()
    {
        if (OperatingSystem.IsWindows()) return;

        var host = await HostAsync(sleepSeconds: 3, readBound: TimeSpan.FromSeconds(1));
        var running = host.ObserveAsync("orders");
        await Task.Delay(300, TestContext.Current.CancellationToken);
        var waiting = await host.CheckSourceAsync("orders", "{}", BindingModes.Compatible);

        Assert.Equal((SourceVerdicts.Unread, true), (waiting.Verdict, waiting.TimedOut));
        Assert.True((await running).TimedOut);
        // On its own, the check runs its child until its bound.
        Assert.True((await host.CheckSourceAsync("orders", "{}", BindingModes.Compatible)).TimedOut);
        Assert.False((await host.ObserveAsync("nowhere")).TimedOut);
    }

    [Fact]
    public async Task A_Read_That_Ends_Once_Its_Host_Is_Stopping_Fails_Its_Call_Rather_Than_Answer()
    {
        if (OperatingSystem.IsWindows()) return;

        var host = await HostAsync(sleepSeconds: 1, readBound: null);
        var running = host.SampleAsync("orders", 1);
        await Task.Delay(200, TestContext.Current.CancellationToken);
        host.Stop();

        Assert.Equal("n1 is stopping: it answers no read.", (await Assert.ThrowsAsync<BrickHost.NoAnswerException>(() => running)).Message);
        // One that arrives now is no brick's failure either, whatever it asks.
        await Assert.ThrowsAsync<BrickHost.NoAnswerException>(() => host.CheckSinkAsync("nowhere", "{}"));
    }

    // A container that stops signals its processes in no order: the host does not know yet that it is stopping when its dtpipe has ended.
    [Theory]
    [InlineData("TERM", 143)]
    [InlineData("INT", 130)]
    public async Task A_Read_Whose_Dtpipe_Was_Told_To_Stop_Fails_Its_Call_And_The_Next_One_Is_Answered(string signal, int exitCode)
    {
        if (OperatingSystem.IsWindows()) return;

        var path = Path.Combine(_dir, "dtpipe");
        var told = Path.Combine(_dir, "told");
        File.WriteAllText(path, $$"""
            #!/bin/sh
            told="$(dirname "$0")/told"
            [ -e "$told" ] && case "$*" in *"$(cat "$told")"*) kill -{{signal}} $$ ;; esac
            printf 'ARROW-BYTES'
            """);
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        var sink = JobYaml.ParseBranch("""{"output":"duck:orders.db","provider-options":{"duck-writer":{"table":"orders"}}}""");
        var host = new BrickHost("n1", [
            new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(Orders)),
            new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, sink)], new DtPipeCommand(path, _dir, new Dictionary<string, string>()), NullLogger.Instance);
        await host.InspectAsync(TestContext.Current.CancellationToken);

        // The dtpipe that is told to stop is the one whose command line holds the word: the first of the read, or the one a preview runs on its sample.
        foreach (var (word, read) in ((string, Func<Task>)[])
            [
                ("", () => host.SampleAsync("orders", 1)), ("", () => host.ObserveAsync("orders")), ("", () => host.CheckSourceAsync("orders", "{}", BindingModes.Compatible)),
                ("", () => host.PreviewAsync("orders", 1)), ("inspect", () => host.PreviewAsync("orders", 1)), ("", () => host.PreviewAsync("orders-out", 1)),
                ("", () => host.CheckSinkAsync("orders-out", "{}")),
            ])
        {
            File.WriteAllText(told, word);
            Assert.Equal($"n1: dtpipe was told to stop during the read (exit code {exitCode}).", (await Assert.ThrowsAsync<BrickHost.NoAnswerException>(read)).Message);
        }

        File.Delete(told);
        Assert.Null((await host.SampleAsync("orders", 1)).Error);
    }
}
