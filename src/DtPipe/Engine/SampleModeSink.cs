using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Engine;

/// <summary>What the engine reads of the sample-mode sink.</summary>
internal interface ISampleModeSink
{
    /// <summary>Rows the pipeline delivered to the writer boundary.</summary>
    long RowsWritten { get; }

    /// <summary>The real writer, held for inspection only — never written to.</summary>
    IDataWriter Inner { get; }
}

/// <summary>
/// Swallows writes so a sample run reaches the writer boundary without touching the target: it takes the batches
/// the chain ends in, as every writer does, so the sampled run is the run.
///
/// The inner writer is held for <see cref="ISchemaInspector"/> only. InitializeAsync,
/// the write methods and CompleteAsync are NEVER forwarded: the target is inspected, never
/// mutated. Constructing a writer does not touch its target — an invariant DryRunSafeWriterTests
/// holds for the catalogue — which is what makes inspection safe.
/// </summary>
internal static class SampleModeSink
{
    /// <summary>Wraps <paramref name="inner"/>, which takes batches, in the sink.</summary>
    public static IDataWriter Wrap(IDataWriter inner) => new SampleModeColumnarSink(
        inner as IColumnarDataWriter
        ?? throw new InvalidOperationException($"Writer '{inner.GetType().Name}' does not take batches: a writer implements IColumnarDataWriter."));
}

internal sealed class SampleModeColumnarSink : IColumnarDataWriter, ISampleModeSink
{
    public SampleModeColumnarSink(IColumnarDataWriter inner) => Inner = inner ?? throw new ArgumentNullException(nameof(inner));

    public IDataWriter Inner { get; }
    public long RowsWritten { get; private set; }

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        => ValueTask.CompletedTask;

    /// <summary>
    /// Takes ownership like any columnar writer (.claude/rules/engine-invariants.md › "RecordBatch ownership") and
    /// disposes. Arrow buffers are off-heap: a sink that only dropped the reference would leak
    /// native memory the GC never reports.
    /// </summary>
    public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        RowsWritten += batch.Length;
        batch.Dispose();
        return ValueTask.CompletedTask;
    }

    public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask DisposeAsync() => Inner.DisposeAsync();
}
