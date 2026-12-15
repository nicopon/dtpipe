using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Null;

/// <summary>
/// Discards every batch it is handed. It exists to measure reader and transformer throughput: the engine hands it
/// the batches the chain ends in, as it hands any writer, so what it measures is the pipeline.
/// </summary>
public class NullDataWriter : IColumnarDataWriter
{
    public string ComponentName => "null";
    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;

    /// <summary>Takes ownership like any columnar writer: Arrow buffers are off-heap, so a
    /// dropped reference is a leak the GC never reports.</summary>
    public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        batch.Dispose();
        return ValueTask.CompletedTask;
    }
    public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
        => throw new NotSupportedException("Executing raw commands is not supported for the null writer.");
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
