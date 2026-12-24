using System.IO.Pipes;
using System.Text;
using System.Text.Json;
using DtPipe.Cli.Worker;
using DtPipe.Jobs;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// Single-use <c>fragment-standby</c> protocol over a dedicated control pipe: announces readiness,
/// exits 0 on EOF, rejects malformed launches with exit 2, and runs a pipeline once with armed values.
/// </summary>
[Collection("console-serial")]
public sealed class FragmentStandbyTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-standby-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { }
    }

    private string NewPipeName()
    {
        var name = "sbtest-" + Guid.NewGuid().ToString("N")[..10];
        return OperatingSystem.IsWindows() ? name : Path.Combine(Path.GetTempPath(), name);
    }

    [Fact]
    public async Task Standby_Announces_Ready_And_Exits_One_When_The_Pipe_Closes_Without_A_Launch()
    {
        var pipeName = NewPipeName();
        await using var server = new NamedPipeServerStream(pipeName, PipeDirection.InOut, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);

        var serveTask = FragmentStandby.ServeAsync(pipeName, edgesOnly: false, TestContext.Current.CancellationToken);
        await server.WaitForConnectionAsync(TestContext.Current.CancellationToken);

        using (var reader = new StreamReader(server, new UTF8Encoding(false), leaveOpen: true))
        {
            var readyLine = await reader.ReadLineAsync(TestContext.Current.CancellationToken);
            Assert.NotNull(readyLine);
            var ready = JsonSerializer.Deserialize<FragmentStandbyProtocol.FragmentStandbyReady>(readyLine, FragmentStandbyProtocol.Json);
            Assert.Equal(FragmentStandbyProtocol.Version, ready?.Protocol);
        }

        server.Dispose();
        Assert.Equal(1, await serveTask.WaitAsync(TimeSpan.FromSeconds(15)));
    }

    [Fact]
    public async Task Standby_Runs_Single_Pipeline_With_Armed_Parameters()
    {
        var pipeName = NewPipeName();
        var jobPath = Path.Combine(_dir, "job.yaml");
        var outPath = Path.Combine(_dir, "out.csv");
        await File.WriteAllTextAsync(jobPath, """
            main:
              input: generate:${{param://rows}}
              parameters:
                rows:
                  type: integer
                  default: 1
              output: csv:__OUT__
            """.Replace("__OUT__", outPath), TestContext.Current.CancellationToken);

        await using var server = new NamedPipeServerStream(pipeName, PipeDirection.InOut, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
        var serveTask = FragmentStandby.ServeAsync(pipeName, edgesOnly: false, TestContext.Current.CancellationToken);
        await server.WaitForConnectionAsync(TestContext.Current.CancellationToken);

        using (var reader = new StreamReader(server, new UTF8Encoding(false), leaveOpen: true))
        await using (var writer = new StreamWriter(server, new UTF8Encoding(false), leaveOpen: true) { NewLine = "\n" })
        {
            var readyLine = await reader.ReadLineAsync(TestContext.Current.CancellationToken);
            Assert.Contains("\"protocol\":1", readyLine);

            var launch = new FragmentStandbyProtocol.FragmentStandbyLaunch(
                ["--job", jobPath, "--no-stats"],
                _dir,
                null,
                new Dictionary<string, string> { ["rows"] = "4" });
            await writer.WriteLineAsync(FragmentStandbyProtocol.Line(launch));
            await writer.FlushAsync(TestContext.Current.CancellationToken);
        }

        server.Dispose();
        var exitCode = await serveTask.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(0, exitCode);

        var lines = await File.ReadAllLinesAsync(outPath, TestContext.Current.CancellationToken);
        // Header + 4 generated rows
        Assert.Equal(5, lines.Length);
    }

    [Fact]
    public async Task Standby_Returns_Exit_Two_On_Invalid_Json()
    {
        var pipeName = NewPipeName();
        await using var server = new NamedPipeServerStream(pipeName, PipeDirection.InOut, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
        var serveTask = FragmentStandby.ServeAsync(pipeName, edgesOnly: false, TestContext.Current.CancellationToken);
        await server.WaitForConnectionAsync(TestContext.Current.CancellationToken);

        using (var reader = new StreamReader(server, new UTF8Encoding(false), leaveOpen: true))
        await using (var writer = new StreamWriter(server, new UTF8Encoding(false), leaveOpen: true) { NewLine = "\n" })
        {
            _ = await reader.ReadLineAsync(TestContext.Current.CancellationToken);
            await writer.WriteLineAsync("{not json");
            await writer.FlushAsync(TestContext.Current.CancellationToken);
        }

        server.Dispose();
        Assert.Equal(2, await serveTask.WaitAsync(TimeSpan.FromSeconds(15)));
    }

    [Fact]
    public async Task Standby_Cursor_Override_Reports_Variable_Origin()
    {
        var pipeName = NewPipeName();
        var jobPath = Path.Combine(_dir, "cursor-job.yaml");
        var outPath = Path.Combine(_dir, "cursor-out.csv");
        await File.WriteAllTextAsync(jobPath, """
            main:
              input: "duck::memory:"
              provider-options:
                duck-reader:
                  query: SELECT id FROM (VALUES (1), (2), (3), (4)) t(id) WHERE id > ${{cursor://|0}} ORDER BY id
              output: csv:__OUT__
            """.Replace("__OUT__", outPath), TestContext.Current.CancellationToken);

        await using var server = new NamedPipeServerStream(pipeName, PipeDirection.InOut, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
        var serveTask = FragmentStandby.ServeAsync(pipeName, edgesOnly: false, TestContext.Current.CancellationToken);
        await server.WaitForConnectionAsync(TestContext.Current.CancellationToken);

        using (var reader = new StreamReader(server, new UTF8Encoding(false), leaveOpen: true))
        await using (var writer = new StreamWriter(server, new UTF8Encoding(false), leaveOpen: true) { NewLine = "\n" })
        {
            _ = await reader.ReadLineAsync(TestContext.Current.CancellationToken);
            var launch = new FragmentStandbyProtocol.FragmentStandbyLaunch(
                ["--job", jobPath, "--no-stats"],
                _dir,
                "2",
                null);
            await writer.WriteLineAsync(FragmentStandbyProtocol.Line(launch));
            await writer.FlushAsync(TestContext.Current.CancellationToken);
        }

        server.Dispose();

        // Capture origin directly via CursorOverride.Arm parity check and run output.
        var (exitCode, stderr) = await CaptureStderrAsync(() => serveTask.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(0, exitCode);
        var lines = await File.ReadAllLinesAsync(outPath, TestContext.Current.CancellationToken);
        Assert.Equal(3, lines.Length); // header + rows 3, 4
        Assert.DoesNotContain("--cursor-from", stderr);

        // Verify origin parity on CursorOverride itself.
        using (DtPipe.Cli.Incremental.CursorOverride.Arm("2", DtPipe.Cli.Incremental.CursorOverride.Variable))
        {
            Assert.Equal("2", DtPipe.Cli.Incremental.CursorOverride.Value);
            Assert.Equal(DtPipe.Cli.Incremental.CursorOverride.Variable, DtPipe.Cli.Incremental.CursorOverride.Origin);
        }
        using (DtPipe.Cli.Incremental.CursorOverride.Arm("2"))
        {
            Assert.Equal("--cursor-from", DtPipe.Cli.Incremental.CursorOverride.Origin);
        }
    }

    [Fact]
    public async Task Program_Main_Does_Not_Inherit_Outer_Armed_Cursor_Or_Parameters()
    {
        var jobPath = Path.Combine(_dir, "hermetic.yaml");
        var outPath = Path.Combine(_dir, "hermetic-out.csv");
        await File.WriteAllTextAsync(jobPath, """
            main:
              input: "duck::memory:"
              parameters:
                rows:
                  type: integer
                  default: 1
              provider-options:
                duck-reader:
                  query: SELECT id FROM (VALUES (1), (2), (3), (4)) t(id) WHERE id > ${{cursor://|0}} AND id <= ${{param://rows}} ORDER BY id
              output: csv:__OUT__
            """.Replace("__OUT__", outPath), TestContext.Current.CancellationToken);

        int exitCode;
        using (DtPipe.Cli.Incremental.CursorOverride.Arm("2"))
        using (DtPipe.Cli.Expressions.ParameterOverride.Arm(new Dictionary<string, string> { ["rows"] = "4" }))
        {
            exitCode = await Program.Main(["--job", jobPath, "--no-stats"]);
        }

        Assert.Equal(0, exitCode);
        var lines = await File.ReadAllLinesAsync(outPath, TestContext.Current.CancellationToken);
        // Header + row 1 only (cursor defaults to 0 and rows defaults to 1, ignoring outer scopes).
        Assert.Equal(2, lines.Length);
    }

    [Fact]
    public async Task Standby_Returns_Exit_One_When_Run_Directory_Cannot_Be_Created()
    {
        var pipeName = NewPipeName();
        var blockerFile = Path.Combine(_dir, "not-a-dir");
        await File.WriteAllTextAsync(blockerFile, "file", TestContext.Current.CancellationToken);
        var badRunDir = Path.Combine(blockerFile, "child");

        await using var server = new NamedPipeServerStream(pipeName, PipeDirection.InOut, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
        var serveTask = FragmentStandby.ServeAsync(pipeName, edgesOnly: false, TestContext.Current.CancellationToken);
        await server.WaitForConnectionAsync(TestContext.Current.CancellationToken);

        using (var reader = new StreamReader(server, new UTF8Encoding(false), leaveOpen: true))
        await using (var writer = new StreamWriter(server, new UTF8Encoding(false), leaveOpen: true) { NewLine = "\n" })
        {
            _ = await reader.ReadLineAsync(TestContext.Current.CancellationToken);
            var launch = new FragmentStandbyProtocol.FragmentStandbyLaunch(["--job", "x.yaml"], badRunDir, null, null);
            await writer.WriteLineAsync(FragmentStandbyProtocol.Line(launch));
            await writer.FlushAsync(TestContext.Current.CancellationToken);
        }

        server.Dispose();
        Assert.Equal(1, await serveTask.WaitAsync(TimeSpan.FromSeconds(15)));
    }

    [Fact]
    public void ReadWorker_Refuses_Fragment_Standby_Command()
    {
        Assert.NotNull(ReadWorker.Refusal([FragmentStandbyProtocol.Command, "pipe-name"]));
    }

    private static async Task<(int ExitCode, string Stderr)> CaptureStderrAsync(Func<Task<int>> action)
    {
        var original = Console.Error;
        var buffer = new StringWriter();
        Console.SetError(buffer);
        try
        {
            var code = await action();
            return (code, buffer.ToString());
        }
        finally
        {
            Console.SetError(original);
        }
    }
}
