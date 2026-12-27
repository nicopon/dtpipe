using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;

namespace DtPipe.Transformers.Arrow.NotNull;

/// <summary>
/// Declares columns never null and holds them to it: the first null stops the run, naming its column and its record. The
/// one way a branch says so of a column its source or a script leaves nullable, so its contract may promise the value.
/// </summary>
public sealed class NotNullDataTransformer(NotNullOptions options) : BaseColumnarTransformer, IRequiresOptions<NotNullOptions>
{
    private readonly string[] _names = [.. options.Columns.Distinct(StringComparer.OrdinalIgnoreCase)];
    private int[] _indices = [];
    private long _received;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        // Every column of a name: a promise kept for the first alone would let the others through.
        _indices = [.. Enumerable.Range(0, columns.Count).Where(i => _names.Contains(columns[i].Name, StringComparer.OrdinalIgnoreCase))];
        var missing = _names.Where(name => !columns.Any(c => c.Name.Equals(name, StringComparison.OrdinalIgnoreCase))).ToList();
        if (missing.Count > 0)
            throw new InvalidOperationException(
                $"--not-null names a column its input does not have: {string.Join(", ", missing.Select(m => $"'{m}'"))}. It has: {string.Join(", ", columns.Select(c => c.Name))}.");

        return new(columns.Select((column, i) => _indices.Contains(i) ? column.Rewritten(PipeColumnInfo.WithNullability(column.Field, false)) : column).ToList());
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_indices.Length == 0) return new(batch);

        var fields = batch.Schema.FieldsList.ToArray();
        foreach (var i in _indices)
        {
            var column = batch.Column(i);
            if (column.NullCount > 0)
                throw new ColumnValueRefusedException(
                    $"Record {_received + Enumerable.Range(0, column.Length).First(column.IsNull) + 1} of the rows --not-null reads",
                    fields[i].Name, ColumnValueRefusedException.TypeOf(fields[i]), "holds a null, which --not-null refuses",
                    "Correct it at the source or in the query that reads it, or take the column out of --not-null. A pipeline may also fill it with --compute, or drop its row with --filter, before this step.");
            fields[i] = PipeColumnInfo.WithNullability(fields[i], false);
        }
        _received += batch.Length;

        var columns = Enumerable.Range(0, batch.ColumnCount).Select(i => ArrowOwnership.RetainArray(batch.Column(i))).ToArray();
        return new(new RecordBatch(new Schema(fields, batch.Schema.Metadata), columns, batch.Length));
    }
}
