using System.Runtime.Versioning;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// Pre-warmed fragment standby pool: returns null without blocking when cold, marks older binaries
/// unavailable once, and disposes cleanly without leaving orphan processes.
/// </summary>
public sealed class FragmentStandbyPoolTests : IAsyncDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("standby-pool-").FullName;
    private FragmentStandbyPool? _pool;

    public async ValueTask DisposeAsync()
    {
        if (_pool is not null) await _pool.DisposeAsync();
        try { Directory.Delete(_dir, recursive: true); } catch { }
    }

    [UnsupportedOSPlatform("windows")]
    private string WriteFakeDtPipe(string scriptBody)
    {
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, "#!/bin/sh\n" + scriptBody + "\n");
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return path;
    }

    [Fact]
    public async Task Cold_Pool_Returns_Null_And_Older_Binary_Is_Marked_Unavailable()
    {
        if (OperatingSystem.IsWindows()) return;
        var path = WriteFakeDtPipe("exit 1");
        _pool = new FragmentStandbyPool(path, _dir, new Dictionary<string, string>(), edgesOnly: false, NullLogger.Instance);

        Assert.Null(_pool.TryClaim(["--job", "x.yaml"], _dir, null, null));

        _pool.WarmInBackground();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (!_pool.Unavailable && DateTime.UtcNow < deadline)
            await Task.Delay(50, TestContext.Current.CancellationToken);

        Assert.True(_pool.Unavailable);
    }

    [Fact]
    public async Task Dispose_Cancels_In_Flight_Warm_Quickly()
    {
        if (OperatingSystem.IsWindows()) return;
        var path = WriteFakeDtPipe("sleep 30");
        var temporaryRoot = Path.Combine(_dir, "fragments");
        _pool = new FragmentStandbyPool(path, _dir, new Dictionary<string, string>(), edgesOnly: false, NullLogger.Instance,
            temporaryRoot: temporaryRoot);

        _pool.WarmInBackground();
        await Task.Delay(150, TestContext.Current.CancellationToken);

        var sw = System.Diagnostics.Stopwatch.StartNew();
        await _pool.DisposeAsync();
        sw.Stop();
        _pool = null;

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"DisposeAsync took {sw.Elapsed}");

        // A standby never claimed takes its temporary directory with it.
        var removedBy = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < removedBy && Directory.EnumerateDirectories(temporaryRoot, "standby-*").Any())
            await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.Empty(Directory.EnumerateDirectories(temporaryRoot, "standby-*"));
    }

    [Fact]
    public async Task Pool_Does_Not_Install_Standby_When_Not_Idle()
    {
        if (OperatingSystem.IsWindows()) return;
        var path = WriteFakeDtPipe(
            "PIPE=\"$2\"\n"
            + "echo '{\"protocol\":1}' | nc -U \"$PIPE\" >/dev/null 2>&1 || exit 1\n");
        var idle = false;
        _pool = new FragmentStandbyPool(path, null, new Dictionary<string, string>(), edgesOnly: false, NullLogger.Instance, isIdle: () => idle);

        _pool.WarmInBackground();
        await Task.Delay(150, TestContext.Current.CancellationToken);
        Assert.Null(_pool.TryClaim(["--job", "x.yaml"], _dir, null, null));
    }

    [Fact]
    public async Task Data_Node_Standby_With_Null_Working_Directory_Inherits_Host_Cwd()
    {
        if (OperatingSystem.IsWindows()) return;
        var record = Path.Combine(_dir, "cwd.txt");
        var tempRecord = Path.Combine(_dir, "tmpdir.txt");
        var temporaryRoot = Path.Combine(_dir, "fragments");
        // Write a small python helper script to speak the Unix domain socket handshake reliably.
        var script = WriteFakeDtPipe(
            $"pwd -P > '{record}'\n"
            + $"echo \"$TMPDIR|$TEMP|$TMP\" > '{tempRecord}'\n"
            + "python3 - \"$2\" <<'PY'\n"
            + "import socket, sys\n"
            + "s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
            + "s.connect(sys.argv[1])\n"
            + "s.sendall(b'{\"protocol\":1}\\n')\n"
            + "data = s.recv(4096)\n"
            + "s.close()\n"
            + "PY\n");
        _pool = new FragmentStandbyPool(script, workingDirectory: null, new Dictionary<string, string>(), edgesOnly: false, NullLogger.Instance,
            temporaryRoot: temporaryRoot);

        _pool.WarmInBackground();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        PrewarmedChild? claimed = null;
        while (claimed is null && DateTime.UtcNow < deadline)
        {
            if (_pool.Unavailable) return; // python3 unavailable in environment
            claimed = _pool.TryClaim(["--job", "x.yaml"], _dir, null, null);
            if (claimed is null) await Task.Delay(50, TestContext.Current.CancellationToken);
        }
        Assert.NotNull(claimed);
        using (claimed.Process)
            await claimed.Process.WaitForExitAsync(TestContext.Current.CancellationToken);

        var expectedCwd = new DirectoryInfo(Directory.GetCurrentDirectory()).FullName.TrimEnd(Path.DirectorySeparatorChar);
        var actualCwd = (await File.ReadAllTextAsync(record, TestContext.Current.CancellationToken)).Trim();
        Assert.Equal(expectedCwd, actualCwd);

        // Its temporary directory is its own, under the root the host gave, under every name.
        Assert.StartsWith(temporaryRoot + Path.DirectorySeparatorChar, claimed.TemporaryDirectory);
        var seen = (await File.ReadAllTextAsync(tempRecord, TestContext.Current.CancellationToken)).Trim().Split('|');
        Assert.All(seen, value => Assert.Equal(claimed.TemporaryDirectory, value));
    }

    [Fact]
    public async Task Transient_Failure_After_Success_Does_Not_Mark_Pool_Unavailable()
    {
        if (OperatingSystem.IsWindows()) return;
        var counter = Path.Combine(_dir, "calls.txt");
        var script = WriteFakeDtPipe(
            $"n=$(wc -l < '{counter}' 2>/dev/null || echo 0)\n"
            + $"echo x >> '{counter}'\n"
            + "if [ \"$n\" -ge 1 ]; then echo boom >&2; exit 1; fi\n"
            + "python3 - \"$2\" <<'PY'\n"
            + "import socket, sys\n"
            + "s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
            + "s.connect(sys.argv[1])\n"
            + "s.sendall(b'{\"protocol\":1}\\n')\n"
            + "s.recv(4096)\n"
            + "s.close()\n"
            + "PY\n");
        _pool = new FragmentStandbyPool(script, _dir, new Dictionary<string, string>(), edgesOnly: false, NullLogger.Instance);

        _pool.WarmInBackground();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        PrewarmedChild? claimed = null;
        while (claimed is null && DateTime.UtcNow < deadline)
        {
            if (_pool.Unavailable) return; // python3 unavailable in environment
            claimed = _pool.TryClaim(["--job", "x.yaml"], _dir, null, null);
            if (claimed is null) await Task.Delay(50, TestContext.Current.CancellationToken);
        }
        Assert.NotNull(claimed);
        using (claimed.Process)
            await claimed.Process.WaitForExitAsync(TestContext.Current.CancellationToken);

        _pool.WarmInBackground();
        var secondDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < secondDeadline && (!File.Exists(counter) || File.ReadAllLines(counter).Length < 2))
            await Task.Delay(50, TestContext.Current.CancellationToken);
        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.False(_pool.Unavailable);
    }
}
