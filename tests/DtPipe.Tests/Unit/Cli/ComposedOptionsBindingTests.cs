using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.Delta;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.S3;
using DtPipe.Cli;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Cli.Services;
using DtPipe.Cli.Split;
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

    [Fact]
    public void Yaml_Binds_The_Azure_Block_Of_A_Delta_Table_In_Azure_And_The_Delta_Block_Wins()
    {
        using var sp = BuildProvider();
        var analysis = sp.GetRequiredService<JobAnalysis>();

        var yaml = """
            main:
              input: "generate:5"
              output: "delta:az://lake/tables/sales"
              provider-options:
                azure:
                  account-name: "from-azure"
                  sas-token: "token-value"
                delta-writer:
                  strategy: "Truncate"
                  account-name: "from-delta"
            """;

        var parsed = analysis.Parse(yaml);
        Assert.Empty(parsed.Errors);

        var registry = sp.GetRequiredService<OptionsRegistry>();
        CreateConfigService(sp).BindOptions(parsed.Jobs["main"], globals: new GlobalOptions { StrictBindings = true });

        Assert.Equal("from-delta", registry.Get<AzureWriterOptions>().AccountName);
        Assert.Equal("token-value", registry.Get<AzureWriterOptions>().SasToken);
        Assert.Equal(DeltaWriteStrategy.Truncate, registry.Get<DeltaWriterOptions>().Strategy);
    }

    [Fact]
    public void Yaml_Binds_The_Azure_Reader_Block_Of_A_Delta_Table_In_Azure()
    {
        using var sp = BuildProvider();
        var analysis = sp.GetRequiredService<JobAnalysis>();

        var yaml = """
            main:
              input: "delta:abfss://lab@acct.dfs.core.windows.net/tables/sales"
              output: "csv:out.csv"
              provider-options:
                azure-reader:
                  sas-token: "token-value"
                delta-reader:
                  version: 3
            """;

        var parsed = analysis.Parse(yaml);
        Assert.Empty(parsed.Errors);

        var registry = sp.GetRequiredService<OptionsRegistry>();
        CreateConfigService(sp).BindOptions(parsed.Jobs["main"], globals: new GlobalOptions { StrictBindings = true });

        Assert.Equal("token-value", registry.Get<AzureReaderOptions>().SasToken);
        Assert.Equal(3, registry.Get<DeltaReaderOptions>().Version);
    }

    [Fact]
    public void Yaml_Does_Not_Lend_The_Azure_Block_To_A_Local_Delta_Table()
    {
        using var sp = BuildProvider();
        var analysis = sp.GetRequiredService<JobAnalysis>();

        var yaml = """
            main:
              input: "generate:5"
              output: "delta:lake/sales"
              provider-options:
                azure:
                  account-name: "acct"
            """;

        var parsed = analysis.Parse(yaml);
        var registry = sp.GetRequiredService<OptionsRegistry>();
        CreateConfigService(sp).BindOptions(parsed.Jobs["main"]);

        Assert.Null(registry.Get<AzureWriterOptions>().AccountName);
    }

    /// <summary>
    /// Only the catalog knows where a table is stored, so the S3 and Azure blocks follow an Iceberg table whatever its
    /// address. A key both carry, an <c>endpoint</c>, stays S3's in the <c>iceberg</c> block.
    /// </summary>
    [Fact]
    public void Yaml_Binds_The_Store_Blocks_Of_An_Iceberg_Table_And_The_Iceberg_Block_Wins()
    {
        using var sp = BuildProvider();
        var analysis = sp.GetRequiredService<JobAnalysis>();

        var yaml = """
            main:
              input: "generate:5"
              output: "iceberg:sales.orders"
              provider-options:
                s3:
                  endpoint: "http://store:8333"
                  region: "from-s3"
                azure:
                  account-name: "lake"
                iceberg:
                  catalog: "http://catalog:8181"
                  strategy: "Upsert"
                  key: "id"
                  region: "from-iceberg"
                  account-key: "from-iceberg"
                  endpoint: "http://iceberg-store:8333"
            """;

        var parsed = analysis.Parse(yaml);
        Assert.Empty(parsed.Errors);

        var registry = sp.GetRequiredService<OptionsRegistry>();
        CreateConfigService(sp).BindOptions(parsed.Jobs["main"], globals: new GlobalOptions { StrictBindings = true });

        Assert.Equal("http://catalog:8181", registry.Get<IcebergWriterOptions>().Catalog);
        Assert.Equal(IcebergWriteStrategy.Upsert, registry.Get<IcebergWriterOptions>().Strategy);
        Assert.Equal("id", registry.Get<IcebergWriterOptions>().Key);
        Assert.Equal("http://iceberg-store:8333", registry.Get<S3WriterOptions>().Endpoint);
        Assert.Equal("from-iceberg", registry.Get<S3WriterOptions>().Region);
        Assert.Equal("lake", registry.Get<AzureWriterOptions>().AccountName);
        Assert.Equal("from-iceberg", registry.Get<AzureWriterOptions>().AccountKey);
        Assert.Null(registry.Get<AzureWriterOptions>().Endpoint);
    }

    [Theory]
    [InlineData("generate:5", "delta:az://lake/t", "azure", "writer")]
    [InlineData("generate:5", "delta:az://lake/t", "azure-writer", "writer")]
    [InlineData("delta:az://lake/t", "csv:out.csv", "azure-reader", "reader")]
    [InlineData("az://c/in.csv", "delta:az://lake/t", "azure", "none")]
    [InlineData("az://c/in.csv", "delta:az://lake/t", "azure-writer", "writer")]
    [InlineData("generate:5", "delta:lake/t", "azure", "none")]
    public void An_Azure_Block_Follows_The_Side_Of_The_Delta_Table_That_Borrows_It(
        string input, string output, string block, string side)
    {
        using var sp = BuildProvider();

        var owners = JobCutter.OwnersOf(input, output, [block],
            sp.GetServices<IStreamReaderFactory>(), sp.GetServices<IDataWriterFactory>());

        Assert.Equal(side == "reader", owners.Reader.Contains(block));
        Assert.Equal(side == "writer", owners.Writer.Contains(block));
        Assert.Equal(side == "none", owners.Unplaceable.Contains(block));
    }
}
