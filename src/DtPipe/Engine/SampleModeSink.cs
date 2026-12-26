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
    /// <summary>Wraps <paramref name="inner"/> in the sink.</summary>
    public static IDataWriter Wrap(IDataWriter inner) => new SampleModeSinkWriter(inner);
}

internal sealed class SampleModeSinkWriter : IDataWriter, ISampleModeSink
{
    public SampleModeSinkWriter(IDataWriter inner) => Inner = inner ?? throw new ArgumentNullException(nameof(inner));

    public IDataWriter Inner { get; }
    public long RowsWritten { get; private set; }

    /// <summary>The real writer's reading of a batch as its target's columns, asked here so a value the run refuses is refused.</summary>
    public IBatchConversion? Conversion { private get; set; }

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        => ValueTask.CompletedTask;

    /// <summary>
    /// Takes ownership like any writer (.claude/rules/engine-invariants.md › "RecordBatch ownership") and
    /// disposes. Arrow buffers are off-heap: a sink that only dropped the reference would leak
    /// native memory the GC never reports.
    /// </summary>
    public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            foreach (var column in Conversion?.Read(batch) ?? [])
                for (var row = 0; column.Converted is { } read && row < batch.Length; row++) read(row);
            RowsWritten += batch.Length;
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask DisposeAsync() => Inner.DisposeAsync();
}
