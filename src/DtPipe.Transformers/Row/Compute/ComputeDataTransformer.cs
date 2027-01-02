using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using DtPipe.Transformers.Services;
using Jint;
using Jint.Native;

namespace DtPipe.Transformers.Row.Compute;

/// <summary>
/// Writes the columns of <c>--compute</c>: each script runs over a view of every row of a batch, and its results build
/// the column it writes.
/// </summary>
public sealed class ComputeDataTransformer : BaseColumnarTransformer, IRequiresOptions<ComputeOptions>
{
    private const int ParallelBatchThreshold = 1024;

    private const string UndefinedAdvice =
        "Return a value, or null for an empty one: a body with statements needs an explicit 'return', and a function "
        + "must be called to give its result.";

    private readonly IJsEngineProvider _jsEngineProvider;
    private readonly Dictionary<string, string> _mappings = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, Type> _typeHints = new(StringComparer.OrdinalIgnoreCase);
    private readonly bool _skipNull;

    private StepScripts? _scripts;
    private PipeColumnInfo[] _outputColumns = [];
    // The column each script writes, by its rank in the output.
    private int[] _written = [];
    // Whether no script depends on the rows that ran before, so that several threads may each take a part of a batch.
    private bool _arePure;

    public ComputeDataTransformer(ComputeOptions options, IJsEngineProvider jsEngineProvider)
    {
        _jsEngineProvider = jsEngineProvider;
        _skipNull = options.SkipNull;

        foreach (var (column, hint) in options.ComputeTypes)
            _typeHints[column] = TypeHelper.RequireTypeHint("--compute-types", column, hint);

        foreach (var mapping in options.Compute)
        {
            var (column, script) = ColumnMapping.Of("compute", mapping, "'COLUMN:script' or 'COLUMN:type:script'", ':');
            if (script.Split(':', 2) is [var hint, var body] && TypeHelper.ParseTypeHint(hint) is { } type)
            {
                _typeHints[column] = type;
                script = body;
            }
            _mappings[column] = script;
        }
    }

    public bool HasScript => _mappings.Count > 0;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(
        IReadOnlyList<PipeColumnInfo> columns,
        CancellationToken ct = default)
    {
        if (!HasScript) return new(columns);

        var output = new List<PipeColumnInfo>(columns);
        var byName = new StepColumns(columns);
        var scripts = new StepScripts(_jsEngineProvider, "row");
        var written = new List<int>();
        _arePure = true;
        foreach (var (name, script) in _mappings)
        {
            if (!byName.TryFind("--compute", name, out var rank))
            {
                rank = byName.Add(name);
                output.Add(new PipeColumnInfo(name, typeof(string), IsNullable: true));
            }

            written.Add(rank);
            _arePure &= JsAstAnalyzer.IsPureForParallel(scripts.Add(script));
        }

        // The script writes the column's values now, so whatever numeric width the source declared no longer describes them: a
        // DECIMAL(10,2) whose script returns a third decimal digit would be refused by a builder held to the source's scale.
        foreach (var rank in written)
            output[rank] = ProducedValue.Written(output[rank], output[rank].ClrType);

        // A type hint describes what a script writes: a column no script writes keeps the cells it came with, so a type for it is refused.
        foreach (var (name, type) in _typeHints)
        {
            if (!byName.TryFind("--compute-types", name, out var rank) || !written.Contains(rank))
                throw new InvalidOperationException(
                    $"--compute-types gives a type to '{name}', which no --compute of its step writes. It writes: {string.Join(", ", written.Select(byName.NameOf))}. "
                    + $"To convert a column, write it: --compute \"{name}:row['{name}']\".");
            output[rank] = ProducedValue.Written(output[rank], type);
        }

        _scripts = scripts;
        _scripts.SetColumns([.. output.Select(c => c.Name)], columns.Count);
        _outputColumns = [.. output];
        _written = [.. written];
        return new(_outputColumns);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_scripts is null) return new(batch);

        var made = Write(batch, _scripts, ct);
        return new(ArrowColumnOperations.Rewrite(batch, _outputColumns,
            rank => System.Array.IndexOf(_written, rank) is >= 0 and var script ? made[script] : null));
    }

    /// <summary>The column each script writes for the rows of <paramref name="batch"/>.</summary>
    private IArrowArray[] Write(RecordBatch batch, StepScripts scripts, CancellationToken ct)
    {
        bool parallel = _arePure
            && batch.Length >= ParallelBatchThreshold
            && Environment.ProcessorCount > 1
            && _jsEngineProvider.EnginePerThread;
        if (!parallel) return WriteRange(batch, scripts, 0, batch.Length);

        // Each range is converted exactly as a whole batch is, by its own builders; the ranges are then
        // joined in row order, so the two paths hold no conversion of their own to drift apart.
        var ranges = Partitioner.Create(0, batch.Length).GetDynamicPartitions().ToArray();
        var parts = new IArrowArray[ranges.Length][];
        try
        {
            try
            {
                Parallel.For(0, ranges.Length, new ParallelOptions { CancellationToken = ct },
                    r => parts[r] = WriteRange(batch, scripts, ranges[r].Item1, ranges[r].Item2));
            }
            catch (AggregateException all)
            {
                ExceptionDispatchInfo.Throw(all.InnerExceptions[0]);
            }

            return ArrowColumnOperations.BuildAll(_written.Length,
                script => ArrowArrayConcatenator.Concatenate([.. parts.Select(part => part[script])])!);
        }
        finally
        {
            foreach (var part in parts)
                foreach (var column in part ?? [])
                    column.Dispose();
        }
    }

    /// <summary>
    /// Runs every script over the rows of <paramref name="start"/> to <paramref name="end"/> and converts each
    /// result into the builder of its output column: the one place the step turns a script's value into a cell,
    /// whatever the size of the batch.
    /// </summary>
    private IArrowArray[] WriteRange(RecordBatch batch, StepScripts stepScripts, int start, int end)
    {
        var scripts = stepScripts.Over(batch);
        var columns = System.Array.ConvertAll(_written, rank => ProducedColumn.For(_outputColumns[rank].Field));
        // Under --compute-skip-null, the input a null of which is kept.
        var keptNulls = System.Array.ConvertAll(_written, rank => _skipNull && rank < batch.ColumnCount ? batch.Column(rank) : null);

        for (int i = start; i < end; i++)
        {
            var row = scripts.Row(i);
            for (int script = 0; script < columns.Length; script++)
            {
                if (keptNulls[script]?.IsNull(i) == true)
                {
                    columns[script].AppendNull();
                    continue;
                }

                try
                {
                    var result = scripts.Run(script, row);
                    RefuseNotFinite(result, columns[script]);
                    JsValueConversion.AppendJsValueToBuilder(columns[script], result, "the script", UndefinedAdvice);
                }
                catch (Exception ex)
                {
                    throw new InvalidOperationException(
                        $"Error evaluating compute script for column '{columns[script].Field.Name}': {ex.Message}", ex);
                }
            }
        }

        return ArrowColumnOperations.BuildAll(columns.Length, script => columns[script].Build());
    }

    private static void RefuseNotFinite(JsValue result, ProducedColumn column)
    {
        if (result.IsNumber() && !double.IsFinite(result.AsNumber()))
            throw new InvalidOperationException(
                $"Compute script for column '{column.Field.Name}' resulted in {result.AsNumber()} (possible division by zero).");
    }
}
