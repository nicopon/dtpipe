using Apache.Arrow;

namespace DtPipe.Core.Abstractions;

using DtPipe.Core.Models;

/// <summary>
/// A source of a pipeline: what a reader factory builds, and the one way the engine reads a source,
/// as Arrow batches.
/// </summary>
public interface IStreamReader : IAsyncDisposable
{
    /// <summary>
    /// Gets the columns of the result set. Available after OpenAsync.
    /// </summary>
    IReadOnlyList<PipeColumnInfo>? Columns { get; }

    /// <summary>
    /// Opens the connection and executes the query.
    /// </summary>
    Task OpenAsync(CancellationToken ct = default);

    /// <summary>
    /// Reads data as a stream of Arrow RecordBatches.
    /// </summary>
    IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(CancellationToken ct = default);

    /// <summary>
    /// Gets the Arrow schema of the stream.
    /// </summary>
    Schema? Schema { get; }
}
