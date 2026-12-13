using Apache.Arrow;
using BenchmarkDotNet.Attributes;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Transformers.Arrow.Format;

namespace DtPipe.Benchmarks;

/// <summary>Templates that read other columns, over a batch of <see cref="RowCount"/> rows.</summary>
[MemoryDiagnoser]
public class FormatDataTransformerBenchmarks
{
    private const int RowCount = 1024;

    private FormatDataTransformer _transformer = null!;
    private RecordBatch _batch = null!;

    [GlobalSetup]
    public async Task Setup()
    {
        var options = new FormatOptions { Format = new[] { "FULLNAME:{FIRST} {LAST}", "PRICE_FMT:{PRICE:0.00} USD" } };
        _transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("FIRST", typeof(string), true),
            new("LAST", typeof(string), true),
            new("PRICE", typeof(decimal), true),
            new("FULLNAME", typeof(string), true),
            new("PRICE_FMT", typeof(string), true)
        };

        await _transformer.InitializeAsync(columns);
        var rows = Enumerable.Range(0, RowCount).Select(i => (IReadOnlyList<object?>)new object?[] { "John", "Doe", 123.456m + i, null, null });
        _batch = ArrowRowConverter.ToRecordBatch(ArrowSchemaFactory.Create(columns), rows, RowCount);
    }

    [GlobalCleanup]
    public void Cleanup() => _batch.Dispose();

    [Benchmark]
    public async Task<int> TransformBatch()
    {
        // The step hands on a new batch, which retains the columns it reuses: the input stays the benchmark's.
        using var output = await _transformer.TransformBatchAsync(_batch);
        return output!.Length;
    }
}
