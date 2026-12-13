using Apache.Arrow;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// A reader of Arrow batches: the one way the engine reads a source.
/// </summary>
public interface IColumnarStreamReader : IStreamReader
{
    /// <summary>
    /// Reads data as a stream of Arrow RecordBatches.
    /// </summary>
    IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(CancellationToken ct = default);

    /// <summary>
    /// Gets the Arrow schema of the stream.
    /// </summary>
    Schema? Schema { get; }
}
