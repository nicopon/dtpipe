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
}
