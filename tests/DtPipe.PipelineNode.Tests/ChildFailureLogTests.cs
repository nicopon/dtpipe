using System.Runtime.Versioning;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DtPipe.PipelineNode.Tests;

/// <summary>
/// A child that exits non-zero is logged with the end of what it printed, where its cause is: its exit code alone says nothing, and
/// its output opens with its topology. A script stands in for dtpipe.
/// </summary>
public class ChildFailureLogTests : IDisposable
{
    private readonly DirectoryInfo _dir = Directory.CreateTempSubdirectory("dtpipe-child-failure-");

    public void Dispose() => _dir.Delete(recursive: true);

    private sealed class Lines : ILogger
    {
        public readonly List<(LogLevel Level, string Text)> Logged = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (Logged) Logged.Add((logLevel, formatter(state, exception)));
        }
    }

    [UnsupportedOSPlatform("windows")]
    private async Task<string?> WarningOfAFailingChildAsync(string stderr)
    {
        var script = Path.Combine(_dir.FullName, "fake-dtpipe.sh");
        await File.WriteAllTextAsync(script, $"#!/bin/sh\nprintf '{stderr}' >&2\nexit 3\n", TestContext.Current.CancellationToken);
        File.SetUnixFileMode(script, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        var logger = new Lines();

        await using var run = new FragmentRun(new FragmentLaunch
        {
            DtPipeExecutable = script,
            FragmentJobPath = Path.Combine(_dir.FullName, "job.yaml"),
            Edges = [new EdgeBinding("in", EdgeDirection.Inbound)],
        }, logger);
        run.Launch();

        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < deadline)
        {
            lock (logger.Logged)
                if (logger.Logged.FirstOrDefault(l => l.Level == LogLevel.Warning) is { Text: { } text }) return text;
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }
        return null;
    }

    [Fact]
    public async Task A_Child_That_Exits_Non_Zero_Is_Logged_With_Its_Last_Lines()
    {
        if (OperatingSystem.IsWindows()) return;

        var warning = await WarningOfAFailingChildAsync("\\n+-- Pipeline --+\\n\\n1\\n2\\n3\\n4\\n5\\nError: the table orders does not exist\\n");

        Assert.NotNull(warning);
        Assert.Contains("child dtpipe exited 3", warning);
        Assert.Contains("Error: the table orders does not exist", warning);
        Assert.DoesNotContain("Pipeline", warning);
        Assert.DoesNotContain("  1", warning);
    }

    [Fact]
    public async Task A_Child_That_Prints_Nothing_Says_So()
    {
        if (OperatingSystem.IsWindows()) return;

        var warning = await WarningOfAFailingChildAsync("");

        Assert.NotNull(warning);
        Assert.Contains("child dtpipe exited 3; the end of its stderr: nothing", warning);
    }
}
