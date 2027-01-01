using AwesomeAssertions;
using DtPipe.Cli.Pipeline;
using DtPipe.Configuration;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Row.Compute;
using DtPipe.Transformers.Row.Window;
using DtPipe.Transformers.Services;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Configuration;

/// <summary>The options a <c>transformers:</c> entry of a job file gives the step it builds.</summary>
public sealed class TransformerYamlTests : IDisposable
{
    private readonly JsEngineProvider _engines = new();

    public void Dispose() => _engines.Dispose();

    [Fact]
    public void WindowTransformer_ShouldLoadFromOptionsScript()
    {
        var options = OptionsOf<WindowOptions>(new WindowDataTransformerFactory(_engines), """
            main:
              input: dummy
              transformers:
                - type: window
                  options:
                    script: 'return rows.map(r => ({ ...r, total: 100 }));'
                    count: 10
            """);

        options.Script.Should().Be("return rows.map(r => ({ ...r, total: 100 }));");
        options.Count.Should().Be(10);
    }

    [Fact]
    public void WindowTransformer_ShouldLoadFromMappingsValues_AsFallback()
    {
        var options = OptionsOf<WindowOptions>(new WindowDataTransformerFactory(_engines), """
            main:
              input: dummy
              transformers:
                - type: window
                  mappings:
                    part1: line1;
                    part2: line2;
            """);

        options.Script.Should().Be("line1;\nline2;");
    }

    [Fact]
    public void ComputeTransformer_ShouldLoadFromMappings()
    {
        var options = OptionsOf<ComputeOptions>(new ComputeDataTransformerFactory(new OptionsRegistry(), _engines), """
            main:
              input: dummy
              transformers:
                - type: compute
                  mappings:
                    Val: r.Price * 2
            """);

        options.Compute.Should().Contain("Val:r.Price * 2");
    }

    /// <summary>What <paramref name="factory"/> is asked to build the first step of the job from.</summary>
    private static TOptions OptionsOf<TOptions>(IDataTransformerFactory factory, string yaml)
    {
        object? given = null;
        var observed = new Mock<IDataTransformerFactory>();
        observed.Setup(f => f.CreateOptionsFromYaml(It.IsAny<TransformerConfig>())).Returns(factory.CreateOptionsFromYaml);
        observed.Setup(f => f.CreateFromOptions(It.IsAny<object>())).Callback<object>(options => given = options).Returns(factory.CreateFromOptions);

        var file = Path.GetTempFileName();
        try
        {
            File.WriteAllText(file, yaml);
            YamlTransformerBuilder.Build(observed.Object, JobFileParser.Parse(file)["main"].Transformers![0]).Should().NotBeNull();
        }
        finally
        {
            File.Delete(file);
        }
        return given.Should().BeOfType<TOptions>().Subject;
    }
}
