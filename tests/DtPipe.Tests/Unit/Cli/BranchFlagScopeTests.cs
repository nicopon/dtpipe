using DtPipe.Adapters.DuckDB;
using DtPipe.Cli;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Cli.Services;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// On a command line of several branches, a flag is the setting of the branch it is written on and of no other.
/// </summary>
public sealed class BranchFlagScopeTests : IDisposable
{
    private readonly ServiceProvider _services;

    public BranchFlagScopeTests()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        _services = services.BuildServiceProvider();
    }

    public void Dispose() => _services.Dispose();

    private (ParsedPipeline Line, Dictionary<string, JobDefinition> Jobs, Dictionary<string, CliJobContext> Contexts) Read(params string[] args)
    {
        var line = new PipelineLexer(_services.GetRequiredService<FlagRegistry>()).Parse(args);
        var (jobs, _, contexts) = PipelineToJobConverter.Convert(line);
        return (line, jobs, contexts);
    }

    [Fact]
    public void The_key_of_one_branchs_writer_is_not_the_key_of_anothers()
    {
        var (line, jobs, contexts) = Read(
            "-i", "generate:1", "--alias", "a", "-o", "duck:a.db", "--table", "one", "--strategy", "Upsert", "--key", "id",
            "-i", "generate:1", "--alias", "b", "-o", "duck:b.db", "--table", "two", "--strategy", "Upsert");
        var options = _services.GetRequiredService<OptionsRegistry>();

        new ProviderConfigurationService(_services.GetServices<ICliContributor>(), options, _services.GetRequiredService<FlagRegistry>())
            .BindOptions(jobs["b"], contexts["b"], line.Globals);

        Assert.Equal("two", options.Get<DuckDbWriterOptions>().Table);
        Assert.Null(options.Get<DuckDbWriterOptions>().Key);
    }
}
