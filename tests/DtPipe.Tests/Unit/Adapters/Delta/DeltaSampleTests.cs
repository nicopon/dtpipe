using System.Collections.Concurrent;
using AwesomeAssertions;
using DtPipe.Cli;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Spectre.Console;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// A sample into a Delta table refuses what the run refuses, with the same text, and creates nothing under the table:
/// the table is judged by the writer's target gate, which reads the log alone.
/// </summary>
[Collection("console-serial")]
public sealed class DeltaSampleTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-sample-").FullName;
    private readonly ServiceProvider _services;

    private const string WallClockSource = "SELECT 1 AS id, TIMESTAMP '2024-07-02 09:00:00' AS seen";

    public DeltaSampleTests()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        services.AddSingleton<IAnsiConsole>(AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(TextWriter.Null), Ansi = AnsiSupport.No, Interactive = InteractionSupport.No,
        }));
        _services = services.BuildServiceProvider();
    }

    public void Dispose()
    {
        _services.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task A_Wall_Clock_With_No_Option_Fails_The_Sample_As_It_Fails_The_Run()
    {
        var table = Path.Combine(_dir, "sales");

        var sample = await RunAsync("-i", "duck::memory:", "-q", WallClockSource, "-o", $"delta:{table}", "--dry-run", "5");
        var run = await RunAsync("-i", "duck::memory:", "-q", WallClockSource, "-o", $"delta:{table}");

        sample.Exit.Should().Be(1);
        run.Exit.Should().Be(1);
        sample.Failure.Should().StartWith("-> TargetRefusedException: The target of the delta writer refuses this run as it stands")
            .And.Contain("'seen': a timestamp without a time zone").And.Contain("--delta-wall-clock");
        run.Failure.Should().Be(sample.Failure);
        Directory.Exists(table).Should().BeFalse();
    }

    [Fact]
    public async Task A_Sample_Creates_Nothing_Under_The_Table_Absent_Or_Existing()
    {
        var table = Path.Combine(_dir, "sales");
        string[] line = ["-i", "duck::memory:", "-q", WallClockSource, "-o", $"delta:{table}", "--delta-wall-clock", "ntz"];

        (await RunAsync([.. line, "--dry-run", "5"])).Exit.Should().Be(0);
        Directory.Exists(table).Should().BeFalse("a sample creates no table");

        (await RunAsync(line)).Exit.Should().Be(0);
        var written = Directory.GetFiles(table, "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal).ToList();
        written.Should().Contain(f => f.EndsWith("00000000000000000000.json", StringComparison.Ordinal));

        (await RunAsync([.. line, "--dry-run", "5"])).Exit.Should().Be(0);
        Directory.GetFiles(table, "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal).Should().Equal(written);
    }

    /// <summary>A pipeline line, read and run as the command line runs one, and the reason its branch failed.</summary>
    private async Task<(int Exit, string? Failure)> RunAsync(params string[] args)
    {
        var flags = _services.GetRequiredService<FlagRegistry>();
        var parsed = new PipelineLexer(flags).Parse(args);
        var (jobs, dag, contexts) = PipelineToJobConverter.Convert(
            parsed,
            _services.GetRequiredService<IEnumerable<IStreamTransformerFactory>>(),
            null,
            _services.GetRequiredService<IEnumerable<IStreamReaderFactory>>(),
            _services.GetRequiredService<IEnumerable<IDataWriterFactory>>(),
            _services.GetRequiredService<IEnumerable<IDataTransformerFactory>>(),
            flags);
        var failures = new ConcurrentDictionary<string, string>();
        var exit = await _services.GetRequiredService<JobService>()
            .ExecutePipelineAsync(jobs, dag, contexts, parsed.Globals, CancellationToken.None, failures);
        return (exit, failures.Values.SingleOrDefault());
    }
}
