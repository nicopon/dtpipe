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
    public async Task Standby_Announces_Ready_And_Exits_Zero_On_Eof()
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
        Assert.Equal(0, await serveTask.WaitAsync(TimeSpan.FromSeconds(15)));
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
}
