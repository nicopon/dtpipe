using System.Runtime.Versioning;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// A host's brick reads go to resident workers: two reads in a row use one process, and a worker that dies between two reads
/// is replaced by the next read, which does not fail.
/// </summary>
public sealed class ReadWorkerPoolTests : IAsyncDisposable
{
    private const string Sink = "output: sqlite:shop.db\nprovider-options:\n  sqlite-writer:\n    table: orders\n";
    private readonly string _dir = Directory.CreateTempSubdirectory("read-worker-pool-").FullName;
    private ReadWorkers? _workers;

    public async ValueTask DisposeAsync()
    {
        if (_workers is not null) await _workers.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    // A dtpipe whose read-worker notes its pid at each start, says it is ready and answers every request line with its id and a
    // file of rows where the request says its standard output goes; any other command is a child, which it notes too.
    [UnsupportedOSPlatform("windows")]
    private BrickHost Host()
    {
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, """
            #!/bin/sh
            here="$(dirname "$0")"
            case "$1" in
              read-worker)
                echo "$$" >> "$here/starts.log"
                echo '{"protocol":1}'
                while IFS= read -r line; do
                  [ -e "$here/told" ] && kill -TERM $$
                  id=$(printf '%s' "$line" | sed 's/.*"id":\([0-9]*\).*/\1/')
                  out=$(printf '%s' "$line" | sed 's/.*"--output","csv:\([^"]*\)".*/\1/')
                  printf 'id\n1\n' > "$out"
                  echo "{\"id\":$id,\"exitCode\":0,\"stderr\":\"\",\"workingSet\":1000}"
                done ;;
              *) echo "child" >> "$here/children.log"; printf 'id\n1\n' ;;
            esac
            """);
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        _workers = new ReadWorkers(path, _dir, new Dictionary<string, string>(), NullLogger.Instance);
        var command = new DtPipeCommand(path, _dir, new Dictionary<string, string>(), _workers);
        return new BrickHost("n1", [new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(Sink))], command, NullLogger.Instance);
    }

    private string[] Starts() => File.Exists(Path.Combine(_dir, "starts.log")) ? File.ReadAllLines(Path.Combine(_dir, "starts.log")) : [];

    [Fact]
    public async Task Two_Previews_Start_One_Worker_And_One_Killed_Between_Reads_Starts_Again()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = Host();
        await host.InspectAsync(TestContext.Current.CancellationToken);
        for (var i = 0; i < 2; i++)
        {
            var preview = await host.PreviewAsync("orders-out", 5);
            Assert.Null(preview.Error);
            Assert.Equal("id\n1\n", preview.Csv);
        }
        var first = Assert.Single(Starts());
        Assert.False(File.Exists(Path.Combine(_dir, "children.log")), "a read of a host with workers starts no child");

        using (var kill = System.Diagnostics.Process.Start("kill", ["-9", first]))
            await kill!.WaitForExitAsync(TestContext.Current.CancellationToken);
        await Task.Delay(500, TestContext.Current.CancellationToken);

        var third = await host.PreviewAsync("orders-out", 5);
        Assert.Null(third.Error);
        Assert.Equal("id\n1\n", third.Csv);
        Assert.Equal(2, Starts().Length);
        Assert.NotEqual(first, Starts()[1]);
    }

    [Fact]
    public async Task A_Read_Whose_Worker_Was_Told_To_Stop_Fails_Its_Call_And_Another_Worker_Serves_The_Next()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = Host();
        await host.InspectAsync(TestContext.Current.CancellationToken);
        var told = Path.Combine(_dir, "told");
        File.WriteAllText(told, "");

        var cut = await Assert.ThrowsAsync<BrickHost.NoAnswerException>(() => host.PreviewAsync("orders-out", 5));
        Assert.Equal("n1: dtpipe was told to stop during the read (exit code 143).", cut.Message);

        File.Delete(told);
        Assert.Equal("id\n1\n", (await host.PreviewAsync("orders-out", 5)).Csv);
        Assert.Equal(2, Starts().Length);
    }
}
