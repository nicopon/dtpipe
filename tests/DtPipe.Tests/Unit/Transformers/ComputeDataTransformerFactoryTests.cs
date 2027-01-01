using AwesomeAssertions;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DtPipe.Transformers.Row.Compute;
using DtPipe.Transformers.Services;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

/// <summary>A script is written in the mapping, or in a file the mapping names with <c>@</c>.</summary>
public sealed class ComputeDataTransformerFactoryTests : IDisposable
{
    private readonly JsEngineProvider _engines = new();
    private readonly string _file = Path.GetTempFileName();

    public void Dispose()
    {
        _engines.Dispose();
        File.Delete(_file);
    }

    [Fact]
    public async Task A_script_written_in_the_mapping_runs()
        => (await Computed("row.NAME.toUpperCase()")).Should().Be("ALICE");

    [Fact]
    public async Task A_script_written_in_a_file_runs()
    {
        File.WriteAllText(_file, "return row.NAME.toUpperCase();");

        (await Computed("@" + _file)).Should().Be("ALICE");
    }

    private async Task<object?> Computed(string script)
    {
        var options = new ComputeOptions { Compute = ["NAME:" + script] };
        var step = (ComputeDataTransformer)new ComputeDataTransformerFactory(_engines).CreateFromOptions(options)!;
        PipeColumnInfo[] columns = [new("NAME", typeof(string), true)];
        await step.InitializeAsync(columns, TestContext.Current.CancellationToken);
        return StepRows.TransformOne(step, columns, ["alice"])![0];
    }
}
