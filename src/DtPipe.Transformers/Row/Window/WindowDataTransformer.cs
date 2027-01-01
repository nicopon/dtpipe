using System.Runtime.CompilerServices;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using DtPipe.Transformers.Services;
using Jint.Native;

namespace DtPipe.Transformers.Row.Window;

/// <summary>
/// Hands the script of <c>--window-script</c> the rows of a window at a time, and writes those it returns. A window holds
/// <c>--window-count</c> rows, or the consecutive ones of one <c>--window-key</c>, or both bounds at once, or every row of the branch.
/// </summary>
public class WindowDataTransformer(WindowOptions options, IJsEngineProvider jsEngineProvider) : BaseColumnarTransformer, IRequiresOptions<WindowOptions>
{
    private readonly ScriptRows _rows = new(
        "--window-script",
        "Return one object per row, as 'rows.map(r => ({ ...r }))', or [] to write none.",
        "Each row object sets every column, null for an empty one: { ...rows[0], total: t } keeps the ones it does not name.",
        key => $"Add the column before the window, --compute \"{key}:null\" --compute-types \"{key}:string\", to keep it.");

    private readonly string _script = options.Script?.Trim() ?? "";
    private readonly int _size = options.Count is { } count ? Math.Max(1, count) : int.MaxValue;

    // The rows of a window the batches so far leave open, and their key.
    private readonly List<object?[]> _open = [];
    private object? _openKey;

    private StepScripts? _scripts;
    private PipeColumnInfo[] _outputColumns = [];
    private Schema? _outputSchema;
    private int? _keyColumn;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(
        IReadOnlyList<PipeColumnInfo> sourceColumns,
        CancellationToken cancellationToken = default)
    {
        if (_script.Length > 0)
        {
            string[] names = [.. sourceColumns.Select(c => c.Name)];
            _scripts = new StepScripts(jsEngineProvider, "rows");
            _scripts.Add(_script);
            _scripts.SetColumns(names, names.Length);
            _rows.SetColumns(names);
        }

        if (!string.IsNullOrWhiteSpace(options.Key))
        {
            _keyColumn = new StepColumns(sourceColumns).TryFind("--window-key", options.Key, out var rank) ? rank
                : throw new ArgumentException($"Window key column '{options.Key}' not found.");
        }

        // The script emits every value of every row it yields, so a decimal keeps no width its source declared (see
        // ComputeDataTransformer for the same rule); every other column keeps its type. Any of them may come out null.
        _outputColumns = [.. sourceColumns.Select(c => c.ClrType == typeof(decimal) ? ProducedValue.Written(c, c.ClrType) : c.Nullable())];
        return new(_outputColumns);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_scripts is null) return new(batch);

        _outputSchema ??= new Schema(_outputColumns.Select(c => c.Field), batch.Schema.Metadata);
        var scripts = _scripts.Over(batch);
        var readers = ArrowTypeMapper.CompileValueReaders(batch);
        Func<int, object?> keyOf = _keyColumn is { } column ? readers[column] : static _ => null;

        ProducedColumn[]? columns = null;
        int written = 0;
        for (int start = 0, end; start < batch.Length; start = end)
        {
            var key = keyOf(start);
            if (_open.Count > 0 && !Equals(key, _openKey)) CloseOpen();

            // The rows that go on the same window: up to its size, and to the first row of another key.
            int room = _size - _open.Count;
            end = start + 1;
            while (end < batch.Length && end - start < room && Equals(keyOf(end), key)) end++;
            bool closes = end < batch.Length || end - start == room;

            if (closes && _open.Count == 0)
            {
                Write(scripts.Window(start, end - start));
                continue;
            }

            for (int row = start; row < end; row++)
                _open.Add(Held(readers, row));
            _openKey = key;
            if (closes) CloseOpen();
        }

        return new(columns is null ? null : ProducedColumn.Batch(_outputSchema, columns, written));

        void CloseOpen()
        {
            Write(scripts.Window(_open));
            _open.Clear();
        }

        void Write(JsValue window) => written += Run(scripts, window, columns ??= ProducedColumn.For(_outputSchema));
    }

    private static object?[] Held(Func<int, object?>[] readers, int row)
    {
        var values = new object?[readers.Length];
        for (int column = 0; column < values.Length; column++)
            values[column] = readers[column](row);
        return values;
    }

    public override async IAsyncEnumerable<RecordBatch> FlushBatchAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        await Task.CompletedTask;
        if (_open.Count == 0) yield break;

        var scripts = _scripts!.Over(null);
        var columns = ProducedColumn.For(_outputSchema!);
        int written = Run(scripts, scripts.Window(_open), columns);
        _open.Clear();

        if (ProducedColumn.Batch(_outputSchema!, columns, written) is { } batch)
            yield return batch;
    }

    /// <summary>Writes the rows the script returns for <paramref name="window"/>, and gives their number.</summary>
    private int Run(StepScripts.Runner scripts, JsValue window, ProducedColumn[] columns)
    {
        JsValue result;
        try
        {
            result = scripts.Run(0, window);
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException($"Error evaluating window script: {ex.Message}", ex);
        }
        return _rows.Write(scripts.Engine, result, _script, columns);
    }
}
