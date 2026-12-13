using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Tests.Helpers;

/// <summary>
/// Rows a test states, run through a step that reads batches: they go in as one batch of the columns the step was
/// initialised on, and what the step hands on comes back as rows, each cell read as a writer of rows reads it.
/// </summary>
internal static class StepRows
{
    /// <summary>The rows the step hands on for <paramref name="rows"/>, given as one batch.</summary>
    public static List<object?[]> Transform(IColumnarTransformer step, IReadOnlyList<PipeColumnInfo> columns, params IReadOnlyList<object?>[] rows)
    {
        var input = ArrowRowConverter.ToRecordBatch(ArrowSchemaFactory.Create(columns), rows, rows.Length);
        RecordBatch? output;
        try
        {
            output = step.TransformBatchAsync(input).AsTask().GetAwaiter().GetResult();
        }
        catch
        {
            input.Dispose();
            throw;
        }
        // The engine's rule: a step that hands on another batch leaves the input to its caller.
        if (!ReferenceEquals(output, input)) input.Dispose();
        return RowsOf(output);
    }

    /// <summary>The row the step hands on for <paramref name="row"/>, or null when it hands on none.</summary>
    public static object?[]? TransformOne(IColumnarTransformer step, IReadOnlyList<PipeColumnInfo> columns, IReadOnlyList<object?> row)
        => Transform(step, columns, row).FirstOrDefault();

    /// <summary>The rows the step hands on at the end of the stream.</summary>
    public static List<object?[]> Flush(IColumnarTransformer step)
    {
        var rows = new List<object?[]>();
        var batches = step.FlushBatchAsync().GetAsyncEnumerator();
        try
        {
            while (batches.MoveNextAsync().AsTask().GetAwaiter().GetResult())
                rows.AddRange(RowsOf(batches.Current));
        }
        finally
        {
            batches.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        return rows;
    }

    private static List<object?[]> RowsOf(RecordBatch? batch)
    {
        if (batch is null) return [];
        using (batch)
            return Enumerable.Range(0, batch.Length).Select(i => ArrowRowConverter.ToRow(batch, i)).ToList();
    }
}
