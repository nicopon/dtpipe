using System.Runtime.CompilerServices;
using Apache.Arrow;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Engine;

/// <summary>
/// What a stream in rows was before it left Arrow: its columns, and the fields they were in, read off the first batch
/// taken apart, or off the reader when it hands over rows. A bridge back to Arrow gives a column a row step handed on,
/// the same <see cref="PipeColumnInfo"/>, the field it had, its unit, zone and extension included: a row holds a value
/// and no field, and a timestamp of milliseconds rebuilt from its value would come back in microseconds. A column a row
/// step wrote takes the field its type describes.
/// </summary>
internal sealed class RowOrigin
{
    private readonly IReadOnlyList<PipeColumnInfo> _columns;
    private Schema? _fields;

    public RowOrigin(IReadOnlyList<PipeColumnInfo> columns, Schema? fields)
    {
        _columns = columns;
        _fields = fields;
    }

    /// <summary>The batches of <paramref name="source"/>, as they are, the first one's schema kept as the fields of the rows.</summary>
    public async IAsyncEnumerable<RecordBatch> TakeFieldsOf(IAsyncEnumerable<RecordBatch> source, [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            _fields ??= batch.Schema;
            yield return batch;
        }
    }

    /// <summary>The schema of the batches a bridge builds of rows of <paramref name="columns"/>.</summary>
    public Schema SchemaOf(IReadOnlyList<PipeColumnInfo> columns)
    {
        var fields = new List<Field>(columns.Count);
        foreach (var column in columns)
            fields.Add(FieldOf(column));
        return new Schema(fields, null);
    }

    private Field FieldOf(PipeColumnInfo column)
    {
        if (_fields is not null)
        {
            for (var i = 0; i < _columns.Count; i++)
            {
                if (!ReferenceEquals(_columns[i], column)) continue;
                var at = i < _fields.FieldsList.Count && _fields.FieldsList[i].Name == column.Name ? i : _fields.GetFieldIndex(column.Name);
                // A field no value can be written into (a dictionary, a decimal of 32 bits) is rebuilt from the type its values read as.
                if (at >= 0 && ArrowTypeMapper.HasAppender(_fields.GetFieldByIndex(at).DataType)) return _fields.GetFieldByIndex(at);
            }

            // A struct or a map has no Arrow form of its own type: its field is the only description there is.
            if (!ArrowTypeMapper.TryGetLogicalType(column.ClrType, out _) && _fields.GetFieldIndex(column.Name) is var named and >= 0)
                return _fields.GetFieldByIndex(named);
        }
        return ArrowTypeMapper.GetField(column.Name, column.ClrType, column.IsNullable, column.Precision, column.Scale);
    }
}
