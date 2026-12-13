using System.Runtime.CompilerServices;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Tests.Helpers;

/// <summary>
/// The rows of a reader's batches, for a test that states the rows it expects: each cell is read as a writer of
/// rows reads it (<see cref="ArrowRowConverter.ToRow"/>), and the rows come in chunks of at most
/// <c>batchSize</c>, never across two batches.
/// </summary>
internal static class ReaderRows
{
    public static async IAsyncEnumerable<ReadOnlyMemory<object?[]>> ReadAsRowsAsync(
        this IStreamReader reader, int batchSize, [EnumeratorCancellation] CancellationToken ct = default)
    {
        var columnar = (IColumnarStreamReader)reader;
        await foreach (var batch in columnar.ReadRecordBatchesAsync(ct))
        {
            using (batch)
            {
                for (var start = 0; start < batch.Length; start += batchSize)
                {
                    var rows = new object?[Math.Min(batchSize, batch.Length - start)][];
                    for (var i = 0; i < rows.Length; i++)
                        rows[i] = ArrowRowConverter.ToRow(batch, start + i);
                    yield return rows;
                }
            }
        }
    }
}

/// <summary>
/// A source that hands the engine the rows a test states, as one batch of the columns it declares.
/// </summary>
internal sealed class StatedRowsReader(IReadOnlyList<PipeColumnInfo> columns, params IReadOnlyList<object?>[] rows) : IColumnarStreamReader
{
    public IReadOnlyList<PipeColumnInfo>? Columns => columns;

    public Apache.Arrow.Schema? Schema { get; } = ArrowSchemaFactory.Create(columns);

    public Task OpenAsync(CancellationToken ct = default) => Task.CompletedTask;

    public IAsyncEnumerable<Apache.Arrow.RecordBatch> ReadRecordBatchesAsync(CancellationToken ct = default)
        => Batches(columns, rows);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    /// <summary>The rows as one batch of <paramref name="columns"/>, or none when there is no row.</summary>
    public static async IAsyncEnumerable<Apache.Arrow.RecordBatch> Batches(
        IReadOnlyList<PipeColumnInfo> columns, params IReadOnlyList<object?>[] rows)
    {
        await Task.Yield();
        if (rows.Length > 0)
            yield return ArrowRowConverter.ToRecordBatch(ArrowSchemaFactory.Create(columns), rows, rows.Length);
    }
}
