using System.Collections.Concurrent;
using AwesomeAssertions;
using DeltaLake.Tests;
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

    /// <summary>
    /// What the table and the columns refuse of an Upsert, its key missing, a key column the source lacks, a file with a
    /// deletion vector, a sample refuses as the run does, in the same words, and neither touches the table.
    /// </summary>
    [Theory]
    [InlineData("no key", "--strategy Upsert needs --key, the columns that match a row")]
    [InlineData("absent column", "'code': is a column of --key, which the source lacks: id, label.")]
    [InlineData("deletion vectors", "dtpipe cannot upsert into this table, for 'deletionVectors'")]
    public async Task A_Keyed_Run_The_Table_Refuses_Fails_The_Sample_As_It_Fails_The_Run(string @case, string reason)
    {
        var table = @case == "deletion vectors" ? DeltaFixtures.CopyTo("deletion_vectors", _dir) : Path.Combine(_dir, "customers");
        string[] key = @case switch { "no key" => [], "absent column" => ["--key", "id,code"], _ => ["--key", "id"] };
        string[] line = ["-i", "duck::memory:", "-q", KeyedSource, "-o", $"delta:{table}", "--strategy", "Upsert", .. key];
        var files = FilesUnder(table);

        var sample = await RunAsync([.. line, "--dry-run", "5"]);
        var run = await RunAsync(line);

        sample.Exit.Should().Be(1);
        run.Exit.Should().Be(1);
        sample.Failure.Should().StartWith("-> TargetRefusedException: The target of the delta writer refuses this run as it stands")
            .And.Contain(reason);
        run.Failure.Should().Be(sample.Failure);
        FilesUnder(table).Should().Equal(files);
    }

    [Fact]
    public async Task An_Upsert_And_An_Ignore_Take_Their_Key_From_The_Command_Line()
    {
        var table = Path.Combine(_dir, "customers");
        (await RunAsync("-i", "duck::memory:", "-q", "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, label)", "-o", $"delta:{table}")).Exit.Should().Be(0);

        (await RunAsync("-i", "duck::memory:", "-q", "SELECT * FROM (VALUES (2, 'B'), (3, 'c')) t(id, label)",
            "-o", $"delta:{table}", "--strategy", "Upsert", "--key", "id")).Exit.Should().Be(0);
        (await RunAsync("-i", "duck::memory:", "-q", "SELECT * FROM (VALUES (3, 'C'), (4, 'd')) t(id, label)",
            "-o", $"delta:{table}", "-s", "Ignore", "-k", "id")).Exit.Should().Be(0);

        (await DeltaDataWriterTests.Rows(table)).Should().Equal("1 | a", "2 | B", "3 | c", "4 | d");
    }

    /// <summary>A null key and a key given twice are refused by the run, which commits nothing and leaves no file.</summary>
    [Theory]
    [InlineData("SELECT * FROM (VALUES (2, 'b'), (NULL, 'c')) t(id, label)", "'id'")]
    [InlineData("SELECT * FROM (VALUES (2, 'b'), (2, 'c')) t(id, label)", "carries the key of an earlier record of the source, in --key 'id'")]
    public async Task A_Key_The_Run_Cannot_Match_Fails_It_With_No_Version(string source, string reason)
    {
        var table = Path.Combine(_dir, "customers");
        (await RunAsync("-i", "duck::memory:", "-q", "SELECT 1 AS id, 'a' AS label", "-o", $"delta:{table}")).Exit.Should().Be(0);
        var files = FilesUnder(table);

        var run = await RunAsync("-i", "duck::memory:", "-q", source, "-o", $"delta:{table}", "--strategy", "Upsert", "--key", "id");

        run.Exit.Should().Be(1);
        run.Failure.Should().Contain(reason).And.Contain("Record 2");
        FilesUnder(table).Should().Equal(files);
    }

    private const string KeyedSource = "SELECT 1::INT AS id, 'x' AS label";

    private static List<string> FilesUnder(string directory)
        => Directory.Exists(directory)
            ? Directory.GetFiles(directory, "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal).ToList()
            : [];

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
