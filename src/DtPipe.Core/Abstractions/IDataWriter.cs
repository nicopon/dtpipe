using Apache.Arrow;

namespace DtPipe.Core.Abstractions;

using DtPipe.Core.Models;

/// <summary>
/// Interface for data writers: the engine hands every writer Arrow batches
/// </summary>
public interface IDataWriter : IAsyncDisposable
{
    /// <summary>
    /// Initialize the writer with column metadata.
    /// </summary>
    ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default);

    /// <summary>
    /// Writes an Arrow RecordBatch to the target.
    /// The writer takes exclusive ownership of the RecordBatch and is responsible for its disposal.
    /// The pipeline orchestrator will NOT dispose of the batch after calling this method.
    /// </summary>
    ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default);

    /// <summary>
    /// Complete writing and flush all buffers.
    /// </summary>
    ValueTask CompleteAsync(CancellationToken ct = default);

    /// <summary>
    /// Execute a raw command (e.g. SQL) against the target.
    /// </summary>
    ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default);
}
