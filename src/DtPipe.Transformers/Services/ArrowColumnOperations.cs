using Apache.Arrow;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Transformers.Services;

/// <summary>What the columnar transformers do to whole columns.</summary>
internal static class ArrowColumnOperations
{
    /// <summary>The <paramref name="count"/> columns <paramref name="build"/> makes, by rank. When one fails, those made before it are disposed.</summary>
    public static IArrowArray[] BuildAll(int count, Func<int, IArrowArray> build)
    {
        var columns = new IArrowArray[count];
        try
        {
            for (int rank = 0; rank < count; rank++)
                columns[rank] = build(rank);
            return columns;
        }
        catch
        {
            foreach (var column in columns)
                column?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The batch a step makes of <paramref name="batch"/>: each column <paramref name="write"/> gives, under the field
    /// <paramref name="columns"/> announces, and every other, for which it gives null, as it came. A rank past the last column of
    /// <paramref name="batch"/> is a column the step adds.
    /// </summary>
    /// <remarks>
    /// The segment runner disposes the input once the step has answered, so a column handed on is retained: without that the result would
    /// read freed buffers.
    /// </remarks>
    public static RecordBatch Rewrite(RecordBatch batch, IReadOnlyList<PipeColumnInfo> columns, Func<int, IArrowArray?> write)
    {
        var fields = new Field[columns.Count];
        var arrays = BuildAll(columns.Count, rank =>
        {
            var written = write(rank);
            fields[rank] = written is null ? batch.Schema.GetFieldByIndex(rank) : columns[rank].Field;
            return written ?? ArrowOwnership.RetainArray(batch.Column(rank));
        });
        return new RecordBatch(new Schema(fields, batch.Schema.Metadata), arrays, batch.Length);
    }
}
