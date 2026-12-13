using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Transformers.Arrow.Filter;
using DtPipe.Transformers.Row.Compute;
using DtPipe.Transformers.Row.Expand;
using DtPipe.Transformers.Row.Window;
using DtPipe.Transformers.Services;
using AwesomeAssertions;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

/// <summary>
/// Every transformer that evaluates JavaScript per row goes through one Jint engine for the whole
/// run, so a byte retained per row grows with the row count, whatever the batches the rows come in. These tests hold the retention per row
/// under a ceiling far below a leak (kilobytes per row) and above measurement noise.
/// </summary>
[Collection(MemoryMeasurementCollection.Name)]
public class JsTransformerRetentionTests : IDisposable
{
    private const int Rows = 200_000;
    private const int WarmUpRows = 1_000;
    private const double MaxRetainedBytesPerRow = 150;
    private const int BatchRows = 1_000;

    private static readonly IReadOnlyList<PipeColumnInfo> Columns = [new("Id", typeof(long), false)];

    private readonly JsEngineProvider _jsEngineProvider = new();

    public void Dispose() => _jsEngineProvider.Dispose();

    [Fact]
    public async Task Compute_DoesNotRetainMemoryPerRow()
    {
        var transformer = new ComputeDataTransformer(
            new ComputeOptions { Compute = ["c:'x'"] }, _jsEngineProvider);
        await transformer.InitializeAsync(Columns);

        RetainedBytesPerRow(transformer).Should().BeLessThan(MaxRetainedBytesPerRow);
    }

    [Fact]
    public async Task Expand_DoesNotRetainMemoryPerRow()
    {
        var transformer = new ExpandDataTransformer(
            new ExpandOptions { Expand = ["return [row];"] }, _jsEngineProvider);
        await transformer.InitializeAsync(Columns);

        RetainedBytesPerRow(transformer).Should().BeLessThan(MaxRetainedBytesPerRow);
    }

    [Fact]
    public async Task Window_DoesNotRetainMemoryPerRow()
    {
        var transformer = new WindowDataTransformer(
            new WindowOptions { Count = 5, Script = "rows" }, _jsEngineProvider);
        await transformer.InitializeAsync(Columns);

        RetainedBytesPerRow(transformer).Should().BeLessThan(MaxRetainedBytesPerRow);
    }

    [Fact]
    public async Task Filter_OutsideTheSimplePath_DoesNotRetainMemoryPerRow()
    {
        // A plain comparison is evaluated without JavaScript; the disjunction forces Jint.
        var transformer = new FilterDataTransformer(
            new FilterOptions { Filters = ["row.Id % 2 === 0 || row.Id >= 0"] }, _jsEngineProvider);
        await transformer.InitializeAsync(Columns);

        RetainedBytesPerRow(transformer).Should().BeLessThan(MaxRetainedBytesPerRow);
    }

    private static double RetainedBytesPerRow(IColumnarTransformer transformer)
    {
        Run(transformer, WarmUpRows);

        var before = GC.GetTotalMemory(forceFullCollection: true);
        Run(transformer, Rows);
        var after = GC.GetTotalMemory(forceFullCollection: true);

        return (after - before) / (double)Rows;
    }

    /// <summary>Runs <paramref name="rows"/> rows through the transformer, in batches it hands back or replaces.</summary>
    private static void Run(IColumnarTransformer transformer, int rows)
    {
        for (var start = 0; start < rows; start += BatchRows)
        {
            var count = Math.Min(BatchRows, rows - start);
            var ids = new Int64Array.Builder();
            for (var i = 0; i < count; i++) ids.Append(start + i);
            var input = new RecordBatch(new Schema([new Field("Id", Int64Type.Default, false)], null), [ids.Build()], count);

            var output = transformer.TransformBatchAsync(input).AsTask().GetAwaiter().GetResult();
            if (!ReferenceEquals(output, input)) output?.Dispose();
            input.Dispose();
        }
    }
}
