using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Csv;
using DtPipe.Cli;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Cli.Services;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Spectre.Console;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

public class ComposedOptionsBindingTests
{
    private static ServiceProvider BuildProvider()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        services.AddSingleton<IAnsiConsole>(AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(new StringWriter()),
            Ansi = AnsiSupport.No,
            Interactive = InteractionSupport.No,
        }));
        return services.BuildServiceProvider();
    }

    private static ProviderConfigurationService CreateConfigService(IServiceProvider sp)
        => new(
            sp.GetServices<ICliContributor>(),
            sp.GetRequiredService<OptionsRegistry>(),
            sp.GetRequiredService<FlagRegistry>());

    [Fact]
    public void Cli_Accepts_Matching_Format_Flag_Under_Azure_And_Exports_To_ProviderOptions()
    {
        using var sp = BuildProvider();
        var readers = sp.GetServices<IStreamReaderFactory>();
        var writers = sp.GetServices<IDataWriterFactory>();

        var args = new[]
        {
            "-i", "az://c/in.csv", "--csv-separator", "|",
            "-o", "az://c/out.csv", "--csv-separator", ";", "--azure-account-name", "acct"
        };

        var parsed = new PipelineLexer(sp.GetRequiredService<FlagRegistry>()).Parse(args);
        var (jobs, _, contexts) = PipelineToJobConverter.Convert(
            parsed,
            readerFactories: readers,
            writerFactories: writers);

        var (alias, job) = jobs.Single();
        Assert.NotNull(job.ProviderOptions);
        Assert.Equal("|", job.ProviderOptions!["azure-reader"]["separator"]?.ToString());
        Assert.Equal(";", job.ProviderOptions["azure-writer"]["separator"]?.ToString());
        Assert.Equal("acct", job.ProviderOptions["azure-writer"]["account-name"]?.ToString());

        var registry = sp.GetRequiredService<OptionsRegistry>();
        var configSvc = CreateConfigService(sp);
        configSvc.BindOptions(job, contexts[alias], parsed.Globals);

        Assert.Equal("|", registry.Get<CsvReaderOptions>().Separator);
        Assert.Equal(";", registry.Get<CsvWriterOptions>().Separator);
        Assert.Equal("acct", registry.Get<AzureWriterOptions>().AccountName);
    }

    [Fact]
    public void Cli_Refuses_Mismatched_Format_Flag_Under_Azure_Parquet()
    {
        using var sp = BuildProvider();
        var readers = sp.GetServices<IStreamReaderFactory>();
        var writers = sp.GetServices<IDataWriterFactory>();

        var args = new[]
        {
            "-i", "generate:1",
            "-o", "az://c/out.parquet", "--csv-separator", ";"
        };

        var parsed = new PipelineLexer(sp.GetRequiredService<FlagRegistry>()).Parse(args);
        var ex = Assert.Throws<InvalidOperationException>(() =>
            PipelineToJobConverter.Convert(parsed, readerFactories: readers, writerFactories: writers));

        Assert.Contains("--csv-separator", ex.Message);
    }

    [Fact]
    public void Yaml_Validates_And_Binds_Composed_Azure_And_Csv_Options()
    {
        using var sp = BuildProvider();
        var analysis = sp.GetRequiredService<JobAnalysis>();

        var yaml = """
            main:
              input: "generate:5"
              output: "az://c/out.csv"
              provider-options:
                azure-writer:
                  account-name: "acct"
                  separator: ";"
                  header: false
            """;

        var parsed = analysis.Parse(yaml);
        Assert.Empty(parsed.Errors);

        var registry = sp.GetRequiredService<OptionsRegistry>();
        var configSvc = CreateConfigService(sp);
        configSvc.BindOptions(parsed.Jobs["main"], globals: new GlobalOptions { StrictBindings = true });

        Assert.Equal("acct", registry.Get<AzureWriterOptions>().AccountName);
        Assert.Equal(";", registry.Get<CsvWriterOptions>().Separator);
        Assert.False(registry.Get<CsvWriterOptions>().Header);
    }

    [Fact]
    public void Yaml_Refuses_Csv_Option_When_Azure_Target_Is_Parquet()
    {
        using var sp = BuildProvider();
        var analysis = sp.GetRequiredService<JobAnalysis>();

        var yaml = """
            main:
              input: "generate:5"
              output: "az://c/out.parquet"
              provider-options:
                azure-writer:
                  account-name: "acct"
                  separator: ";"
            """;

        var parsed = analysis.Parse(yaml);
        Assert.NotEmpty(parsed.Errors);
        Assert.Contains("separator", parsed.Errors[0], StringComparison.OrdinalIgnoreCase);

        var configSvc = CreateConfigService(sp);
        Assert.Throws<InvalidOperationException>(() =>
            configSvc.BindOptions(parsed.Jobs["main"], globals: new GlobalOptions { StrictBindings = true }));
    }
}
