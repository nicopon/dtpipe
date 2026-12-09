using Apache.Arrow;
using Apache.Arrow.Types;
using BenchmarkDotNet.Attributes;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Benchmarks;

/// <summary>
/// The kernel that gathers rows buffer by buffer, on the three jobs the pipeline gives it: a sampled
/// batch (<c>--dry-run</c> sampling), a filtered batch (<c>--filter</c>) and a dictionary-encoded column
/// decoded to its values (an ENUM column read by the DuckDB or Parquet reader). Each call works on a
/// batch of the size a reader hands over.
/// </summary>
[MemoryDiagnoser]
public class ArrowTakeBenchmarks
{
    private const int Rows = 8_192;

    private RecordBatch _batch = null!;
    private RecordBatch _encoded = null!;
    private Schema _decodedSchema = null!;
    private int[] _sampled = null!;
    private int[] _filtered = null!;

    [GlobalSetup]
    public void Setup()
    {
        var ids = new Int64Array.Builder();
        var amounts = new DoubleArray.Builder();
        var names = new StringArray.Builder();
        var states = new StringArray.Builder();
        var codes = new Int32Array.Builder();
        var labels = new[] { "pending", "shipped", "delivered", "returned", "lost" };
        for (var i = 0; i < Rows; i++)
        {
            ids.Append(i);
            amounts.Append(i * 0.25);
            if (i % 11 == 0) names.AppendNull(); else names.Append($"customer-{i:D6}-{i % 97}");
            states.Append(labels[i % labels.Length]);
            codes.Append(i % labels.Length);
        }

        var schema = new Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("amount", DoubleType.Default, true))
            .Field(new Field("name", StringType.Default, true))
            .Field(new Field("state", StringType.Default, false))
            .Build();
        var idArray = ids.Build();
        _batch = new RecordBatch(schema, [idArray, amounts.Build(), names.Build(), states.Build()], Rows);

        var dictionaryValues = new StringArray.Builder();
        foreach (var label in labels) dictionaryValues.Append(label);
        var dictionaryType = new DictionaryType(Int32Type.Default, StringType.Default, false);
        var encodedSchema = new Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("state", dictionaryType, true))
            .Build();
        _decodedSchema = ArrowDictionaries.Decode(encodedSchema);
        _encoded = new RecordBatch(
            encodedSchema,
            [ArrowOwnership.RetainArray(idArray), new DictionaryArray(dictionaryType, codes.Build(), dictionaryValues.Build())],
            Rows);

        var random = new Random(1);
        _sampled = Enumerable.Range(0, Rows).Where(_ => random.NextDouble() <= 0.1).ToArray();
        _filtered = Enumerable.Range(0, Rows).Where(i => i % 2 == 0).ToArray();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _batch.Dispose();
        _encoded.Dispose();
    }

    [Benchmark]
    public int Sample()
    {
        using var taken = ArrowTake.Take(_batch, _sampled);
        return taken.Length;
    }

    [Benchmark]
    public int Filter()
    {
        using var taken = ArrowTake.Take(_batch, _filtered);
        return taken.Length;
    }

    [Benchmark]
    public int DecodeEnum()
    {
        // Decode owns the batch it is given: a retained view stands in, so every call starts from the same buffers.
        using var decoded = ArrowDictionaries.Decode(ArrowOwnership.RetainAll(_encoded), _decodedSchema);
        return decoded.Length;
    }
}
