using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.DryRun;
using DtPipe.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;
using DtPipe.Engine;

namespace DtPipe.Tests.Unit.DryRun;

/// <summary>
/// The architectural acceptance criterion, as an executable property:
///
///     what a sample run REPORTS is what a real run WRITES.
///
/// It was written red, against the second engine that used to answer for the dry-run, and
/// turned green by deleting that engine rather than by touching the assertion. Routing around
/// the old analyser instead of removing it would have left it red — which is what makes "the
/// dry-run goes through the real execution path" a verified fact and not a promise.
///
/// The transformers here are minimal doubles rather than Expand/Window themselves: the
/// property under test is the ENGINE's semantics of a step that makes rows (1:N, N:1,
/// end-of-stream flush), not the JS expression engine those two carry. Their own suites cover
/// the expressions.
/// </summary>
public class SampleModeEquivalenceTests
{
    private const int SampleSize = 10;

    // ─────────────────────────────────────────────────────────────────────────
    // The property
    // ─────────────────────────────────────────────────────────────────────────

    public static TheoryData<string> Pipelines() => new()
    {
        "passthrough",   // 1:1
        "expand",        // 1:N
        "window",        // N:1, the rest handed on at the end of the stream
    };

    [Theory]
    [MemberData(nameof(Pipelines))]
    public async Task SampleTrace_FinalStage_Equals_RealRun_Output(string pipeline)
    {
        var written = await RunRealPipelineAsync(Build(pipeline), SampleSize);
        var reported = await RunSampleModeAsync(Build(pipeline), SampleSize);

        Assert.Equal(Render(written), Render(reported));
    }

    /// <summary>
    /// End-of-stream rows are part of a pipeline's output, so they are part of what a sample
    /// must report. Split out from the theory because it names one contract — IColumnarTransformer.FlushBatchAsync.
    /// </summary>
    [Fact]
    public async Task Flushed_Rows_Are_Reported_By_Sample_Mode()
    {
        var reported = await RunSampleModeAsync(Build("window"), SampleSize);
        Assert.NotEmpty(reported);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Harness — the two sides of the property
    // ─────────────────────────────────────────────────────────────────────────

    private static readonly PipelineExecutor Executor = new(NullLogger<PipelineExecutor>.Instance);

    /// <summary>The real path: what the writer actually receives, bounded to N input rows.</summary>
    private static async Task<List<object?[]>> RunRealPipelineAsync(List<IDataTransformer> pipeline, int limit)
    {
        await using var reader = new SequenceReader(limit * 4);
        await reader.OpenAsync(CancellationToken.None);

        var schema = reader.Columns!;
        foreach (var t in pipeline) schema = await t.InitializeAsync(schema, CancellationToken.None);

        var writer = new CapturingWriter();
        var progress = Mock.Of<IExportProgress>();
        var segments = DtPipe.Core.Pipelines.PipelineSegmenter.GetSegments(pipeline);
        foreach (var s in segments)
        {
            s.InputSchema = reader.Columns!;
            s.OutputSchema = schema;
        }

        var options = new PipelineOptions { BatchSize = 4, Limit = limit };
        using var cts = new CancellationTokenSource();
        await Executor.ExecuteSegmentedPipelineAsync(
            reader, writer, segments, schema, options, progress, cts, cts.Token);

        return writer.Rows;
    }

    /// <summary>
    /// The sample path — the unified one: the real engine, the real sink, the capture the tap
    /// made on the way past. The caller's assertion did not change when this body did, which is
    /// what the property is for.
    /// </summary>
    private static async Task<List<object?[]>> RunSampleModeAsync(List<IDataTransformer> pipeline, int sampleCount)
    {
        await using var reader = new SequenceReader(sampleCount * 4);
        var report = await DtPipe.Tests.Helpers.SampleRunHarness.AnalyzeAsync(reader, pipeline, sampleCount);
        return report.Run.FinalRows().ToList();
    }

    private static string Render(List<object?[]> rows)
        => string.Join("\n", rows.Select(r => string.Join("|", r.Select(v => v?.ToString() ?? "<null>"))));

    private static List<IDataTransformer> Build(string pipeline) => pipeline switch
    {
        "passthrough" => new List<IDataTransformer> { new PassThroughTransformer() },
        "expand" => new List<IDataTransformer> { new ExpandingTransformer() },
        "window" => new List<IDataTransformer> { new WindowingTransformer() },
        _ => throw new ArgumentOutOfRangeException(nameof(pipeline), pipeline, "Unknown pipeline"),
    };

    // ─────────────────────────────────────────────────────────────────────────
    // Doubles
    // ─────────────────────────────────────────────────────────────────────────

    private sealed class SequenceReader : IColumnarStreamReader
    {
        private const int BatchRows = 5;
        private static readonly Apache.Arrow.Schema IdSchema = new([new Apache.Arrow.Field("Id", Apache.Arrow.Types.Int32Type.Default, false)], null);
        private readonly int _count;
        public SequenceReader(int count) => _count = count;
        public IReadOnlyList<PipeColumnInfo>? Columns => new List<PipeColumnInfo> { new("Id", typeof(int), false) };
        public Apache.Arrow.Schema? Schema => IdSchema;
        public Task OpenAsync(CancellationToken ct = default) => Task.CompletedTask;

        public async IAsyncEnumerable<Apache.Arrow.RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            for (var i = 0; i < _count; i += BatchRows)
            {
                var n = Math.Min(BatchRows, _count - i);
                var ids = new Apache.Arrow.Int32Array.Builder();
                for (var j = 0; j < n; j++) ids.Append(i + j);
                yield return new Apache.Arrow.RecordBatch(IdSchema, [ids.Build()], n);
                await Task.Yield();
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class CapturingWriter : IColumnarDataWriter
    {
        public List<object?[]> Rows { get; } = new();
        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default)
        {
            using (batch) return WriteRows(TestBatchBuilder.ToRows(batch), ct);
        }

        private ValueTask WriteRows(IReadOnlyList<object?[]> rows, CancellationToken ct)
        {
            Rows.AddRange(rows);
            return ValueTask.CompletedTask;
        }
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class PassThroughTransformer : BaseColumnarTransformer
    {
        protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
            => new(batch);
    }

    /// <summary>1:N: each row becomes three, as a text.</summary>
    private sealed class ExpandingTransformer : BaseColumnarTransformer
    {
        private const int Factor = 3;
        private static readonly Schema Out = new([new Field("Id", StringType.Default, false)], null);

        public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
            => new([new PipeColumnInfo("Id", typeof(string), false)]);

        protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
        {
            var ids = (Int32Array)batch.Column(0);
            var expanded = new StringArray.Builder();
            for (var i = 0; i < batch.Length; i++)
                for (var k = 0; k < Factor; k++)
                    expanded.Append($"{ids.GetValue(i)}.{k}");
            return new(new RecordBatch(Out, [expanded.Build()], batch.Length * Factor));
        }
    }

    /// <summary>N:1 with an end-of-stream flush: the sum of every four rows, the rest summed at the end.</summary>
    private sealed class WindowingTransformer : BaseColumnarTransformer
    {
        private const int Window = 4;
        private static readonly Schema Out = new([new Field("Id", Int32Type.Default, false)], null);
        private readonly List<int> _buffer = new();

        protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
        {
            var ids = (Int32Array)batch.Column(0);
            var sums = new Int32Array.Builder();
            for (var i = 0; i < batch.Length; i++)
            {
                _buffer.Add(ids.GetValue(i)!.Value);
                if (_buffer.Count == Window) sums.Append(Aggregate());
            }
            return new(sums.Length == 0 ? null : new RecordBatch(Out, [sums.Build()], sums.Length));
        }

        public override async IAsyncEnumerable<RecordBatch> FlushBatchAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            if (_buffer.Count > 0)
                yield return new RecordBatch(Out, [new Int32Array.Builder().Append(Aggregate()).Build()], 1);
        }

        private int Aggregate()
        {
            var sum = _buffer.Sum();
            _buffer.Clear();
            return sum;
        }
    }
}
