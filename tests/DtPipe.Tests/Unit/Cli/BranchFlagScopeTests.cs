using DtPipe.Adapters.DuckDB;
using DtPipe.Cli;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Cli.Services;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// On a command line of several branches, a flag is the setting of the branch it is written on and of no other. An engine control
/// written before the first branch is every branch's, as it is beside <c>--job</c>.
/// </summary>
public sealed class BranchFlagScopeTests : IDisposable
{
    private static readonly string[] Controls =
        ["--limit", "3", "--batch-size", "7", "--max-batch-bytes", "4096", "--sampling-rate", "0.5", "--sampling-seed", "11", "--prefix", "p_"];

    private static readonly (int Limit, int BatchSize, long Bytes, double Rate, int? Seed, string? Prefix) Given = (3, 7, 4096, 0.5, 11, "p_");
    private static readonly (int Limit, int BatchSize, long Bytes, double Rate, int? Seed, string? Prefix) Untouched = (0, PipelineOptions.DefaultBatchSize, 0, 1.0, null, null);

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

    private static (int, int, long, double, int?, string?) ControlsOf(JobDefinition job) =>
        (job.Limit, job.BatchSize, job.MaxBatchBytes, job.SamplingRate, job.SamplingSeed, job.Prefix);

    [Fact]
    public void An_engine_control_of_the_last_branch_leaves_the_branch_it_reads_alone()
    {
        var jobs = Read(["-i", "generate:10", "--alias", "a", "--from", "a", "--alias", "b", "-o", "b.csv", .. Controls]).Jobs;

        Assert.Equal(Untouched, ControlsOf(jobs["a"]));
        Assert.Equal(Given, ControlsOf(jobs["b"]));
    }

    [Fact]
    public void An_engine_control_of_the_first_branch_leaves_the_next_one_alone()
    {
        var jobs = Read(["-i", "generate:10", "--alias", "a", "-o", "a.csv", .. Controls, "-i", "generate:10", "--alias", "b", "-o", "b.csv"]).Jobs;

        Assert.Equal(Given, ControlsOf(jobs["a"]));
        Assert.Equal(Untouched, ControlsOf(jobs["b"]));
    }

    [Fact]
    public void An_engine_control_written_before_the_first_branch_is_every_branchs_and_a_later_one_may_give_its_own()
    {
        var jobs = Read([.. Controls, "-i", "generate:10", "--alias", "a", "-i", "generate:10", "--alias", "b", "--limit", "1"]).Jobs;

        Assert.Equal(Given, ControlsOf(jobs["a"]));
        Assert.Equal(Given with { Limit = 1 }, ControlsOf(jobs["b"]));
    }

    [Fact]
    public void A_cursor_a_checkpoint_and_a_contract_stay_on_the_branch_that_names_them()
    {
        var jobs = Read("-i", "in.csv", "--alias", "a", "--from", "a", "--alias", "b", "-o", "b.csv",
            "--cursor", "Id", "--state", "s.json", "--checkpoint", "k", "--contract-save", "c.json").Jobs;

        Assert.Equal((null, null, null, null), (jobs["a"].Cursor, jobs["a"].State, jobs["a"].Checkpoint, jobs["a"].ContractSave));
        Assert.Equal(("Id", "s.json", "k", "c.json"), (jobs["b"].Cursor, jobs["b"].State, jobs["b"].Checkpoint, jobs["b"].ContractSave));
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

    [Fact]
    public void A_writer_whose_options_declare_no_flag_for_the_key_is_given_the_one_of_its_branch()
    {
        var (line, jobs, contexts) = Read(
            "-i", "generate:1", "--alias", "a", "-o", "keyed:a", "--key", "id",
            "-i", "generate:1", "--alias", "b", "-o", "keyed:b", "-k", "code",
            "-i", "generate:1", "--alias", "c", "-o", "keyed:c");

        string? KeyOf(string alias)
        {
            var options = new OptionsRegistry();
            new ProviderConfigurationService([new CliDataWriterFactory(new KeyedWriter(), options, _services)], options)
                .BindOptions(jobs[alias], contexts[alias], line.Globals);
            return options.Get<KeyedOptions>().Key;
        }

        Assert.Equal(("id", "code", null), (KeyOf("a"), KeyOf("b"), KeyOf("c")));
    }

    private sealed class KeyedWriter : IProviderDescriptor<IDataWriter>
    {
        public string ComponentName => "keyed";
        public string Category => "Writer Options";
        public Type OptionsType => typeof(KeyedOptions);
        public bool RequiresQuery => false;
        public bool CanHandle(string connectionString) => connectionString.StartsWith("keyed:", StringComparison.Ordinal);
        public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider) => throw new NotSupportedException();
    }

    private sealed class KeyedOptions : IWriterOptions, IKeyAwareOptions
    {
        public static string Prefix => "keyed";
        public static string DisplayName => "Keyed Writer";
        public string? Key { get; set; }
    }
}
