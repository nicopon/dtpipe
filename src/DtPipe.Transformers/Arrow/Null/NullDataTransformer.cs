using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Transformers.Arrow.Null;

/// <summary>
/// Sets specified columns to null. Priority: 10 (First).
/// </summary>
public class NullDataTransformer : BaseColumnarTransformer, IRequiresOptions<DtPipe.Transformers.Arrow.Null.NullOptions>
{
    private readonly HashSet<string> _nullColumns;
    private int[]? _targetIndices;
    private IReadOnlyList<PipeColumnInfo> _outputColumns = [];

    public NullDataTransformer(DtPipe.Transformers.Arrow.Null.NullOptions options)
    {
        _nullColumns = new HashSet<string>(options.Columns.Select(c => c.Trim()), StringComparer.OrdinalIgnoreCase);
    }

    public override async ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        await base.InitializeAsync(columns, ct);
        if (_nullColumns.Count == 0)
        {
            _targetIndices = null;
            return columns;
        }

        NamedColumns.RequireAll("--null", _nullColumns, columns);

        var indices = new List<int>();
        for (var i = 0; i < columns.Count; i++)
        {
            if (_nullColumns.Contains(columns[i].Name))
            {
                indices.Add(i);
            }
        }

        _targetIndices = [.. indices];
        _outputColumns = columns.Select((column, i) => indices.Contains(i) ? column.Nullable() : column).ToList();
        return _outputColumns;
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_targetIndices == null) return new ValueTask<RecordBatch?>(batch);

        var fields = batch.Schema.FieldsList.ToArray();
        var arrays = new IArrowArray[fields.Length];
        for (int i = 0; i < arrays.Length; i++)
        {
            // Aliased columns reused in the output batch — retain so the segment runner can
            // dispose the input without freeing buffers this output still points at. The
            // target indices are overwritten with fresh null arrays just below.
            arrays[i] = ArrowOwnership.RetainArray(batch.Column(i));
        }

        foreach (var idx in _targetIndices)
        {
            fields[idx] = _outputColumns[idx].Field;
            arrays[idx].Dispose();
            arrays[idx] = CreateNullArray(fields[idx], batch.Length);
        }

        return new ValueTask<RecordBatch?>(new RecordBatch(new Schema(fields, batch.Schema.Metadata), arrays, batch.Length));
    }

    private static IArrowArray CreateNullArray(Field field, int length)
    {
        var appender = ArrowTypeMapper.CreateAppender(field);
        for (int i = 0; i < length; i++)
            appender.AppendNull();
        return appender.Build();
    }
}
