using Apache.Arrow;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Tests;

/// <summary>
/// Test helper: builds RecordBatches from object?[] rows and PipeColumnInfo schema,
/// and extracts values from result batches via ArrowTypeMapper.
/// </summary>
internal static class TestBatchBuilder
{
    /// <summary>
    /// Creates a RecordBatch from a schema and a set of rows.
    /// Each row must have the same column count as the schema.
    /// </summary>
    internal static RecordBatch FromRows(IReadOnlyList<PipeColumnInfo> columns, params object?[][] rows)
    {
        var fields = new List<Field>(columns.Count);
        foreach (var col in columns)
            fields.Add(ArrowTypeMapper.GetField(col.Name, col.ClrType, col.IsNullable));
        var appenders = fields.Select(ArrowTypeMapper.CreateAppender).ToArray();

        foreach (var row in rows)
            for (int i = 0; i < columns.Count; i++)
                appenders[i].Append(row[i]);

        var arrays = appenders.Select(a => a.Build()).ToArray();
        return new RecordBatch(new Schema(fields, null), arrays, rows.Length);
    }

    /// <summary>
    /// The records of a batch, each cell read through its column's reading, as a writer reads it.
    /// </summary>
    internal static object?[][] ToRows(RecordBatch batch)
    {
        var cells = ArrowTypeMapper.CompileValueReaders(batch);
        var rows = new object?[batch.Length][];
        for (var r = 0; r < rows.Length; r++)
        {
            rows[r] = new object?[cells.Length];
            for (var c = 0; c < cells.Length; c++) rows[r][c] = cells[c](r);
        }
        return rows;
    }

    /// <summary>
    /// Extracts a value from a RecordBatch, resolving Arrow extension types (e.g. arrow.uuid → Guid).
    /// </summary>
    internal static object? GetVal(RecordBatch batch, int colIdx, int rowIdx)
        => ArrowTypeMapper.GetValueForField(batch.Column(colIdx), batch.Schema.GetFieldByIndex(colIdx), rowIdx);
}
