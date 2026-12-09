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
/// The delta reader on the command line: a sample reads at most its bound and refuses what the run refuses, in the
/// same words, and neither writes under the table. A directory holding a log needs no prefix.
/// </summary>
[Collection("console-serial")]
public sealed class DeltaReadSampleTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-read-sample-").FullName;
    private readonly ServiceProvider _services;

    public DeltaReadSampleTests()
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

    [Theory]
    [InlineData("delta:")]
    [InlineData("")]
    public async Task A_Sample_Reads_At_Most_Its_Bound_And_Writes_Nothing_Under_The_Table(string prefix)
    {
        var table = DeltaFixtures.CopyTo("checkpointed", _dir);
        var files = FilesUnder(table);

        var sample = await RunAsync("-i", prefix + table, "-o", "csv:-", "--dry-run", "3");

        sample.ExitCode.Should().Be(0, sample.FailureText());
        sample.Reports.Values.Single().Samples.Should().HaveCount(3);
        FilesUnder(table).Should().Equal(files);
    }

    /// <summary>A table whose name says Parquet is still a table when it holds a log: no other reader reads a directory.</summary>
    [Fact]
    public async Task A_Table_Whose_Directory_Ends_In_Parquet_Reads_As_A_Table()
    {
        var table = DeltaFixtures.CopyTo("deletion_vectors", _dir);
        var named = table + ".parquet";
        Directory.Move(table, named);

        var sample = await RunAsync("-i", named, "-o", "csv:-", "--dry-run", "10");

        sample.ExitCode.Should().Be(0, sample.FailureText());
        sample.Reports.Values.Single().Samples.Should().HaveCount(5);
    }

    /// <summary>What the table refuses of a read, a sample refuses as the run does, in the same words, naming the way out.</summary>
    [Theory]
    [InlineData("typeWidening", "'typeWidening'")]
    [InlineData("variantType", "'variantType'")]
    [InlineData("catalogManaged", "'catalogManaged'")]
    [InlineData("aFutureFeature", "'aFutureFeature'")]
    [InlineData("column mapping by id", "'columnMapping'")]
    [InlineData("reader version 4", "minReaderVersion 4")]
    [InlineData("version 12", "Version 12 of the Delta table")]
    public async Task A_Read_The_Table_Refuses_Fails_The_Sample_As_It_Fails_The_Run(string @case, string reason)
    {
        var table = @case switch
        {
            "column mapping by id" => DeltaReaderTests.TableWithProtocol(_dir, "{\"minReaderVersion\":2,\"minWriterVersion\":5}", "{\"delta.columnMapping.mode\":\"id\"}"),
            "reader version 4" => DeltaReaderTests.TableWithProtocol(_dir, "{\"minReaderVersion\":4,\"minWriterVersion\":7,\"readerFeatures\":[],\"writerFeatures\":[]}"),
            "version 12" => DeltaFixtures.CopyTo("checkpointed", _dir),
            _ => DeltaReaderTests.TableWithProtocol(_dir, $"{{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"{@case}\"],\"writerFeatures\":[\"{@case}\"]}}"),
        };
        string[] version = @case == "version 12" ? ["--delta-version", "12"] : [];
        string[] line = ["-i", $"delta:{table}", .. version, "-o", "csv:-"];
        var files = FilesUnder(table);

        var sample = await RunAsync([.. line, "--dry-run", "5"]);
        var run = await RunAsync(line);

        sample.ExitCode.Should().Be(1);
        run.ExitCode.Should().Be(1);
        sample.FailureText().Should().Contain(reason);
        if (@case != "version 12") sample.FailureText().Should().Contain("delta_scan");
        run.FailureText().Should().Be(sample.FailureText());
        FilesUnder(table).Should().Equal(files);
    }

    private static List<string> FilesUnder(string directory)
        => Directory.GetFiles(directory, "*", SearchOption.AllDirectories)
            .Select(f => f + ":" + new FileInfo(f).Length).Order(StringComparer.Ordinal).ToList();

    /// <summary>A pipeline line, read and run as the command line runs one.</summary>
    private Task<RunOutcome> RunAsync(params string[] args)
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
        return _services.GetRequiredService<JobRunner>().RunAsync(jobs, dag, contexts, parsed.Globals, CancellationToken.None);
    }
}
