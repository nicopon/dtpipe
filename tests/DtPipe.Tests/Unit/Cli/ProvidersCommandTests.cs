using System.Text.Json;
using DtPipe.Cli.Commands;
using DtPipe.Cli.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Transformers.Services;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

[Collection("console-serial")]
public class ProvidersCommandTests
{
    private static async Task<(string Stdout, int ExitCode)> RunAsync(IServiceProvider sp, params string[] args)
    {
        var prev = Console.Out;
        var captured = new StringWriter();
        Console.SetOut(captured);
        try
        {
            var exit = await new ProvidersCommand(sp).Parse(args).InvokeAsync();
            return (captured.ToString(), exit);
        }
        finally { Console.SetOut(prev); }
    }

    private static IServiceProvider Services()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Json_Lists_Every_Registered_Component_On_Stdout()
    {
        var sp = Services();

        var (stdout, exit) = await RunAsync(sp, "--format", "json");

        Assert.Equal(0, exit);
        var entries = JsonDocument.Parse(stdout).RootElement.EnumerateArray().ToList();
        var expected = sp.GetServices<IStreamReaderFactory>().Count()
            + sp.GetServices<IDataWriterFactory>().Count()
            + sp.GetServices<IStreamTransformerFactory>().Count()
            + sp.GetServices<IDataTransformerFactory>().Count();
        Assert.Equal(expected, entries.Count);

        foreach (var reader in sp.GetServices<IStreamReaderFactory>())
            Assert.Contains(entries, e => e.GetProperty("name").GetString() == reader.ComponentName && e.GetProperty("kind").GetString() == "reader");
        foreach (var writer in sp.GetServices<IDataWriterFactory>())
            Assert.Contains(entries, e => e.GetProperty("name").GetString() == writer.ComponentName && e.GetProperty("kind").GetString() == "writer");
        foreach (var processor in sp.GetServices<IStreamTransformerFactory>())
            Assert.Contains(entries, e => e.GetProperty("name").GetString() == processor.ComponentName && e.GetProperty("kind").GetString() == "stream-processor");
        // Only a transformer says whether it is declarative, and one that is what a step of a job file gives it.
        Assert.All(entries, e => Assert.Equal(e.GetProperty("kind").GetString() == "transformer", e.TryGetProperty("declarative", out _)));
        Assert.All(entries, e => Assert.All(["mapped", "options"],
            key => Assert.Equal(e.TryGetProperty("declarative", out var said) && said.GetBoolean(), e.TryGetProperty(key, out _))));
        // What 'mappings:' holds is no option, and a transformer it does not feed names its columns by its options.
        string Step(string name) => entries.Single(e => e.GetProperty("name").GetString() == name && e.GetProperty("kind").GetString() == "transformer") is var step
            ? $"{step.GetProperty("mapped").GetBoolean()} {string.Join(',', step.GetProperty("options").EnumerateArray().Select(o => o.GetString()))}" : "";
        Assert.Equal("True ", Step("null"));
        Assert.Equal("True skip-null", Step("mask"));
        Assert.Equal("False project,drop,rename", Step("project"));
    }

    /// <summary>
    /// A data node lets a brick carry a step on this word alone, so a transformer handed what runs a script, or what reads a file its
    /// options name, never gives it: the rule reads the constructors, and a new transformer falls under it without being listed.
    /// </summary>
    [Fact]
    public async Task Json_Calls_No_Transformer_Declarative_That_Runs_A_Script_Or_Reads_A_File()
    {
        var (stdout, _) = await RunAsync(Services(), "--format", "json");
        var published = JsonDocument.Parse(stdout).RootElement.EnumerateArray()
            .Where(e => e.GetProperty("kind").GetString() == "transformer")
            .ToDictionary(e => e.GetProperty("name").GetString()!, e => e.GetProperty("declarative").GetBoolean());

        var transformers = ComponentCatalog.Discover(typeof(JsEngineProvider).Assembly).Transformers;
        Assert.Equal(transformers.Select(t => t.ComponentName).Order(), published.Keys.Order());
        var handedCode = transformers
            .Where(t => t.ImplementationType.GetConstructors().SelectMany(c => c.GetParameters())
                .Any(p => typeof(IJsEngineProvider).IsAssignableFrom(p.ParameterType) || p.ParameterType == typeof(IStringContentResolver)))
            .Select(t => t.ComponentName).ToList();

        Assert.NotEmpty(handedCode);
        Assert.All(handedCode, name => Assert.False(published[name], name));
        Assert.Contains(true, published.Values);
    }

    [Fact]
    public async Task The_Table_Leaves_Stdout_Empty()
    {
        var (stdout, exit) = await RunAsync(Services());

        Assert.Equal(0, exit);
        Assert.Equal("", stdout);
    }
}
