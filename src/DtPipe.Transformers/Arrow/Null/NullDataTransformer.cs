using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using DtPipe.Transformers.Services;

namespace DtPipe.Transformers.Arrow.Null;

/// <summary>
/// Sets specified columns to null. Priority: 10 (First).
/// </summary>
public class NullDataTransformer(NullOptions options) : BaseColumnarTransformer, IRequiresOptions<NullOptions>
{
    private readonly HashSet<string> _nullColumns = new(options.Columns.Select(c => c.Trim()), StringComparer.OrdinalIgnoreCase);
    private PipeColumnInfo[] _outputColumns = [];

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        NamedColumns.RequireAll("--null", _nullColumns, columns);
        _outputColumns = [.. columns.Select(column => _nullColumns.Contains(column.Name) ? column.Nullable() : column)];
        return new(_outputColumns);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
        => new(_nullColumns.Count == 0 ? batch : ArrowColumnOperations.Rewrite(batch, _outputColumns,
            rank => _nullColumns.Contains(_outputColumns[rank].Name) ? Nulls(_outputColumns[rank].Field, batch.Length) : null));

    private static IArrowArray Nulls(Field field, int length)
    {
        var appender = ArrowTypeMapper.CreateAppender(field);
        for (int i = 0; i < length; i++)
            appender.AppendNull();
        return appender.Build();
    }
}
