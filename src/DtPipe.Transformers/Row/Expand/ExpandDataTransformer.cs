using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using DtPipe.Transformers.Services;
using Jint;
using Jint.Native;
using Jint.Native.Object;

namespace DtPipe.Transformers.Row.Expand;

/// <summary>
/// Writes, in place of each row, the rows a script of <c>--expand</c> returns for it. Scripts chain: each reads the rows the one
/// before it returned.
/// </summary>
public class ExpandDataTransformer(ExpandOptions options, IJsEngineProvider jsEngineProvider) : BaseColumnarTransformer, IRequiresOptions<ExpandOptions>
{
    private readonly ScriptRows _rows = new(
        "--expand",
        "Map each element onto a row — 'row.tags.map(t => ({ ...row, tag: t }))' — and declare the column it adds with "
          + "--expand-types \"tag:string\".",
        "Each row object sets every column, null for an empty one: { ...row, tag: t } keeps the ones it does not name.",
        key => $"Declare it with --expand-types \"{key}:string\" to keep it.");

    private readonly string[] _expressions = [.. (options.Expand ?? []).Select(expression => expression.Trim())];
    private StepScripts? _scripts;
    private PipeColumnInfo[] _outputColumns = [];
    private JsAstAnalyzer.ExpandUnnestPlan? _unnestPlan;

    internal bool UsesNativeFastPath => _expressions.Length == 0 || _unnestPlan is not null;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(
        IReadOnlyList<PipeColumnInfo> sourceColumns,
        CancellationToken cancellationToken = default)
    {
        if (_expressions.Length == 0) return new(sourceColumns);

        var scripts = new StepScripts(jsEngineProvider, "row");
        foreach (var expression in _expressions) scripts.Add(expression);

        var columns = new List<PipeColumnInfo>(sourceColumns);
        var byName = new StepColumns(sourceColumns);
        var declared = new List<int>();
        foreach (var (name, hint) in options.ExpandTypes)
        {
            var type = string.IsNullOrWhiteSpace(hint) ? typeof(string) : TypeHelper.RequireTypeHint("--expand-types", name, hint);
            if (byName.TryFind("--expand-types", name, out var rank))
            {
                // The script writes the retyped column's values: no width the source declared describes them.
                columns[rank] = ProducedValue.Written(columns[rank], type);
            }
            else
            {
                // Appended, never inserted: a row of a batch is read as the first columns.
                rank = byName.Add(name);
                columns.Add(new PipeColumnInfo(name, type, IsNullable: true));
            }
            declared.Add(rank);
        }

        // The unnest fills the target alone and hands every other column on as it came: it answers for no other one that is declared.
        _unnestPlan = _expressions.Length == 1
            && JsAstAnalyzer.TryMatchExpandUnnest(_expressions[0], sourceColumns, columns) is { } plan
            && declared.TrueForAll(rank => rank == plan.TargetColumnIndex) ? plan : null;

        // A script may write a null into any column. The unnest announces the same: what a branch announces never depends on
        // whether its script has the form the fast path reads.
        _outputColumns = [.. columns.Select(column => column.Nullable())];

        string[] names = [.. columns.Select(column => column.Name)];
        _rows.SetColumns(names);
        scripts.SetColumns(names, sourceColumns.Count);
        _scripts = scripts;
        return new(_outputColumns);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_scripts is null) return new(batch);
        if (batch.Length == 0) return new(result: null);

        // The unnest hands the list's values on as they are, so it needs a list without a null whose element is exactly the
        // column it fills.
        if (_unnestPlan is { } plan
            && batch.Column(plan.ListColumnIndex) is ListArray { NullCount: 0 } lists
            && MovesAsIs(((ListType)lists.Data.DataType).ValueField, _outputColumns[plan.TargetColumnIndex].Field))
        {
            return new(Unnest(batch, lists, plan.TargetColumnIndex));
        }

        return new(RunScripts(batch, _scripts.Over(batch)));
    }

    // The unnest hands the list's values over as they are, so the target field must describe them exactly.
    // A TypeId alone leaves a decimal's precision and scale, a timestamp's unit and zone and a fixed width
    // unchecked: the batch's schema would then misdescribe the buffer, and every reader would misread it.
    // A nested type takes the JavaScript path.
    internal static bool MovesAsIs(Field values, Field target)
    {
        if (!target.IsNullable && values.IsNullable)
            return false;

        // An extension name or a decimal's undeclared mark changes how a cell reads, so the fields carry the same metadata.
        return values.DataType is not NestedType
            && ArrowTypeEquality.SameMetadata(values, target)
            && ArrowTypeEquality.Same(values.DataType, target.DataType);
    }

    /// <summary>A row per element of <paramref name="lists"/>: the element under <paramref name="target"/>, beside the row that holds the list.</summary>
    private RecordBatch? Unnest(RecordBatch batch, ListArray lists, int target)
    {
        var offsets = lists.ValueOffsets;
        int first = offsets[0];
        int length = offsets[batch.Length] - first;
        if (length == 0) return null;

        var rows = new int[length];
        for (int row = 0; row < batch.Length; row++)
            rows.AsSpan(offsets[row] - first, offsets[row + 1] - offsets[row]).Fill(row);

        // The other columns keep the types they came in.
        var fields = _outputColumns.Select((column, rank) => rank == target || rank >= batch.ColumnCount
            ? column.Field
            : PipeColumnInfo.WithNullability(batch.Schema.GetFieldByIndex(rank), true));
        var columns = ArrowColumnOperations.BuildAll(_outputColumns.Length, rank => rank == target
            ? ArrowArrayFactory.SliceShared(lists.Values, first, length)
            : ArrowTake.Take(batch.Column(rank), rows));
        return new RecordBatch(new Schema(fields, batch.Schema.Metadata), columns, length);
    }

    private RecordBatch? RunScripts(RecordBatch batch, StepScripts.Runner scripts)
    {
        var schema = new Schema(_outputColumns.Select(column => column.Field), batch.Schema.Metadata);
        var columns = ProducedColumn.For(schema);
        int written = 0;
        int last = _expressions.Length - 1;

        for (int i = 0; i < batch.Length; i++)
        {
            // What a script before the last returns is held for the next one: the first reads the row of the batch.
            List<object?[]>? held = null;
            for (int script = 0; script < last; script++)
                held = [.. Given(held, i).SelectMany(row => _rows.Read(scripts.Engine, Run(script, row), _expressions[script])).Select(Held)];

            foreach (var row in Given(held, i))
                written += _rows.Write(scripts.Engine, Run(last, row), _expressions[last], columns);
        }

        return ProducedColumn.Batch(schema, columns, written);

        IEnumerable<JsValue> Given(List<object?[]>? held, int row) => held is null ? [scripts.Row(row)] : held.Select(scripts.Row);

        JsValue Run(int script, JsValue row)
        {
            try
            {
                return scripts.Run(script, row);
            }
            catch (Exception ex)
            {
                throw new InvalidOperationException(
                    $"--expand could not evaluate {ScriptRows.Quote(_expressions[script])}: {ex.Message}. "
                  + "It takes a JavaScript expression over 'row' — a bare column name is not one, "
                  + "write 'row.<column>'.", ex);
            }
        }
    }

    // Undefined is held as it is: a later --expand may set the column, and the cell refuses it otherwise.
    private object?[] Held(ObjectInstance row)
    {
        var values = new object?[_outputColumns.Length];
        for (int column = 0; column < values.Length; column++)
        {
            var value = _rows.Cell(row, column);
            values[column] = value.IsUndefined() ? value : JsValueConversion.JsValueToClr(value);
        }
        return values;
    }
}
