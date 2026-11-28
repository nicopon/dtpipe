using System.Runtime.Versioning;
using DtPipe.PipelineNode.Hosting;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>A node announces what its dtpipe binary says of itself, and nothing when it says nothing usable.</summary>
public sealed class DtPipeVersionTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-version-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    [UnsupportedOSPlatform("windows")]
    private DtPipeCommand Binary(string script)
    {
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, "#!/bin/sh\n" + script + "\n");
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return new DtPipeCommand(path, _dir, new Dictionary<string, string>());
    }

    [Fact]
    public async Task The_Version_Is_What_The_Binary_Prints_After_Its_Name()
    {
        if (OperatingSystem.IsWindows()) return;
        var (version, failure) = await Binary("echo 'dtpipe 1.9.0+abc123'").VersionAsync(TestContext.Current.CancellationToken);
        Assert.Equal("1.9.0+abc123", version);
        Assert.Null(failure);
    }

    [Theory]
    [InlineData("echo 'dtpipe 1.9.0'; exit 1")]
    [InlineData("echo 'something else'")]
    [InlineData("echo 'dtpipe '")]
    public async Task A_Binary_That_Fails_Or_Says_Anything_Else_Gives_No_Version(string script)
    {
        if (OperatingSystem.IsWindows()) return;
        var (version, failure) = await Binary(script).VersionAsync(TestContext.Current.CancellationToken);
        Assert.Null(version);
        Assert.Contains("it exited with", failure);
    }

    [Fact]
    public async Task A_Failing_Binary_That_Writes_Both_Stdout_And_Stderr_Reports_Stderr()
    {
        if (OperatingSystem.IsWindows()) return;
        var (version, failure) = await Binary("echo 'dtpipe 1.9.0'; echo 'missing runtime' >&2; exit 1").VersionAsync(TestContext.Current.CancellationToken);
        Assert.Null(version);
        Assert.Contains("missing runtime", failure);
        Assert.DoesNotContain("1.9.0", failure);
    }

    [Fact]
    public async Task A_Binary_That_Does_Not_Start_Gives_No_Version_And_Its_Name()
    {
        var path = Path.Combine(_dir, "missing");
        var (version, failure) = await new DtPipeCommand(path, _dir, new Dictionary<string, string>()).VersionAsync(TestContext.Current.CancellationToken);
        Assert.Null(version);
        Assert.Contains($"the program '{path}' was not found", failure);
    }
}
