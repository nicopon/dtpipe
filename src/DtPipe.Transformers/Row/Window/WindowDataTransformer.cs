using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Services;
using Jint;
using Jint.Native;

namespace DtPipe.Transformers.Row.Window;

public class WindowDataTransformer : BaseColumnarTransformer, IRequiresOptions<DtPipe.Transformers.Row.Window.WindowOptions>
{
    private readonly WindowOptions _options;
    private readonly IJsEngineProvider _jsEngineProvider;
    private readonly ConditionalWeakTable<Engine, CompiledWindowState> _engineCache = new();

    private readonly ScriptRows _rows = new(
        "--window-script",
        "Return one object per row, as 'rows.map(r => ({ ...r }))', or [] to write none.",
        key => $"Add the column before the window, --compute \"{key}:null\" --compute-types \"{key}:string\", to keep it.");

    private readonly List<object?[]> _buffer = new();
    private object? _lastKey = null;

    private string[]? _columnNames;
    private IReadOnlyList<PipeColumnInfo>? _outputColumns;
    private Schema? _outputBatchSchema;
    private string? _wrappedScript;
    private int _keyColumnIndex = -1;

    public WindowDataTransformer(WindowOptions options, IJsEngineProvider jsEngineProvider)
    {
        _options = options;
        _jsEngineProvider = jsEngineProvider;
    }

    public override async ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(
        IReadOnlyList<PipeColumnInfo> sourceColumns,
        CancellationToken cancellationToken = default)
    {
        await base.InitializeAsync(sourceColumns, cancellationToken);

        _columnNames = sourceColumns.Select(c => c.Name).ToArray();
        _rows.SetColumns(_columnNames);

        if (!string.IsNullOrWhiteSpace(_options.Script))
        {
            var engine = _jsEngineProvider.GetEngine();
            var (fn, compiledBody) = JsScriptCompiler.Compile(engine, "rows", _options.Script);
            _wrappedScript = compiledBody;
            _engineCache.AddOrUpdate(engine, CreateState(engine, fn));
        }

        if (!string.IsNullOrWhiteSpace(_options.Key))
        {
            int idx = -1;
            for (int i = 0; i < sourceColumns.Count; i++)
            {
                if (sourceColumns[i].Name.Equals(_options.Key, StringComparison.OrdinalIgnoreCase))
                {
                    idx = i;
                    break;
                }
            }
            if (idx < 0)
                throw new ArgumentException($"Window key column '{_options.Key}' not found.");
            _keyColumnIndex = idx;
        }

        // The script emits every value of every row it yields, so a decimal keeps no width its source declared (see
        // ComputeDataTransformer for the same rule); every other column keeps its field. Its batches declare every
        // column nullable, since a script may return null.
        _outputColumns = sourceColumns.Select(c => c.Field.DataType is Decimal128Type or Decimal256Type or Decimal32Type or Decimal64Type
            ? c.Rewritten(ArrowTypeMapper.GetField(c.Name, c.ClrType, c.IsNullable))
            : c).ToList();
        return _outputColumns;
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_wrappedScript == null || _columnNames == null || _outputColumns == null)
            return new ValueTask<RecordBatch?>(batch);

        EnsureOutputBatchSchema(batch.Schema);
        if (batch.Length == 0)
            return new ValueTask<RecordBatch?>(result: null);

        int len = batch.Length;
        var readers = ArrowTypeMapper.CompileValueReaders(batch);

        // Window-all (no count, no key): buffer everything until FlushBatchAsync.
        if (!_options.Count.HasValue && _keyColumnIndex < 0)
        {
            for (int i = 0; i < len; i++)
                _buffer.Add(MaterializeRow(readers, i));
            return new ValueTask<RecordBatch?>(result: null);
        }

        var engine = _jsEngineProvider.GetEngine();
        var state = GetOrCreateState(engine);

        ProducedColumn[]? appenders = null;
        int outRowCount = 0;

        void EnsureBuilders()
        {
            if (appenders != null) return;
            appenders = CreateAppenders(_outputBatchSchema!);
        }

        if (_keyColumnIndex < 0)
        {
            int windowCount = _options.Count!.Value;
            int pos = 0;

            if (_buffer.Count > 0)
            {
                int needed = Math.Max(0, windowCount - _buffer.Count);
                int take = Math.Min(needed, len);
                for (int i = 0; i < take; i++)
                    _buffer.Add(MaterializeRow(readers, pos++));

                if (_buffer.Count >= windowCount)
                {
                    EnsureBuilders();
                    outRowCount += ExecuteWindowRowsIntoBuilders(engine, state, appenders!);
                    _buffer.Clear();
                }
            }

            if (pos + windowCount <= len)
            {
                EnsureBuilders();
                var arrowPool = state.EnsureArrowPool(windowCount);
                foreach (var slot in arrowPool) slot.BindBatch(batch);

                if (windowCount <= 0)
                {
                    while (pos < len)
                    {
                        _buffer.Add(MaterializeRow(readers, pos++));
                        outRowCount += ExecuteWindowRowsIntoBuilders(engine, state, appenders!);
                        _buffer.Clear();
                    }
                }
                else
                {
                    while (pos + windowCount <= len)
                    {
                        for (int k = 0; k < windowCount; k++)
                            arrowPool[k].SetRowIndex(pos + k);

                        var result = EvaluateWindow(engine, state.Function, state.ArrowWindow(windowCount));
                        outRowCount += AppendResultArrayToBuilders(engine, result, appenders!, state.ColJsKeys);
                        pos += windowCount;
                    }
                }
            }

            while (pos < len)
                _buffer.Add(MaterializeRow(readers, pos++));
        }
        else
        {
            int maxWindow = _options.Count ?? int.MaxValue;
            var keyReader = readers[_keyColumnIndex];
            bool arrowBound = false;
            int pos = 0;

            while (pos < len)
            {
                if (_buffer.Count > 0)
                {
                    var key = keyReader(pos);
                    if (!Equals(key, _lastKey))
                    {
                        EnsureBuilders();
                        outRowCount += ExecuteWindowRowsIntoBuilders(engine, state, appenders!);
                        _buffer.Clear();
                        continue;
                    }

                    _buffer.Add(MaterializeRow(readers, pos++));
                    if (_buffer.Count >= maxWindow)
                    {
                        EnsureBuilders();
                        outRowCount += ExecuteWindowRowsIntoBuilders(engine, state, appenders!);
                        _buffer.Clear();
                    }
                }
                else
                {
                    var runKey = keyReader(pos);
                    int runEnd = pos + 1;
                    int limit = pos + maxWindow;
                    if (limit < pos) limit = int.MaxValue; // overflow guard when maxWindow == int.MaxValue
                    int cap = Math.Min(len, limit);

                    while (runEnd < cap && Equals(keyReader(runEnd), runKey))
                        runEnd++;

                    bool closesInBatch = runEnd < len || (runEnd - pos) >= maxWindow;
                    if (closesInBatch)
                    {
                        EnsureBuilders();
                        int runLen = runEnd - pos;
                        var arrowPool = state.EnsureArrowPool(runLen);
                        if (!arrowBound)
                        {
                            foreach (var slot in arrowPool) slot.BindBatch(batch);
                            arrowBound = true;
                        }
                        else
                        {
                            for (int k = 0; k < runLen; k++) arrowPool[k].BindBatch(batch);
                        }

                        for (int k = 0; k < runLen; k++)
                            arrowPool[k].SetRowIndex(pos + k);

                        var result = EvaluateWindow(engine, state.Function, state.ArrowWindow(runLen));
                        outRowCount += AppendResultArrayToBuilders(engine, result, appenders!, state.ColJsKeys);
                        _lastKey = runKey;
                        pos = runEnd;
                    }
                    else
                    {
                        for (int i = pos; i < runEnd; i++)
                            _buffer.Add(MaterializeRow(readers, i));
                        _lastKey = runKey;
                        pos = runEnd;
                    }
                }
            }
        }

        if (appenders == null || outRowCount == 0)
            return new ValueTask<RecordBatch?>(result: null);

        return new ValueTask<RecordBatch?>(BuildBatchFromBuilders(appenders, outRowCount));
    }

    public override async IAsyncEnumerable<RecordBatch> FlushBatchAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_buffer.Count == 0 || _wrappedScript == null || _columnNames == null || _outputColumns == null)
            yield break;

        _outputBatchSchema ??= new Schema(_outputColumns.Select(c => c.IsNullable
            ? c.Field
            : new Field(c.Name, c.Field.DataType, nullable: true, c.Field.HasMetadata ? c.Field.Metadata : null)).ToList(), null);

        var engine = _jsEngineProvider.GetEngine();
        var state = GetOrCreateState(engine);

        var appenders = CreateAppenders(_outputBatchSchema);

        int outRowCount = ExecuteWindowRowsIntoBuilders(engine, state, appenders);
        _buffer.Clear();

        if (outRowCount > 0)
            yield return BuildBatchFromBuilders(appenders, outRowCount);

        await Task.CompletedTask;
    }

    private static ProducedColumn[] CreateAppenders(Schema schema)
        => schema.FieldsList.Select(ProducedColumn.For).ToArray();

    private RecordBatch BuildBatchFromBuilders(ProducedColumn[] appenders, int rowCount)
    {
        var outArrays = new IArrowArray[appenders.Length];
        try
        {
            for (int c = 0; c < appenders.Length; c++)
                outArrays[c] = appenders[c].Build();

            return new RecordBatch(_outputBatchSchema!, outArrays, rowCount);
        }
        catch
        {
            for (int i = 0; i < outArrays.Length; i++)
                outArrays[i]?.Dispose();
            throw;
        }
    }

    private void EnsureOutputBatchSchema(Schema inputSchema)
    {
        if (_outputBatchSchema != null) return;

        var fields = new Field[inputSchema.FieldsList.Count];
        for (int i = 0; i < fields.Length; i++)
        {
            var f = inputSchema.GetFieldByIndex(i);
            if (f.DataType is Decimal128Type or Decimal256Type or Decimal32Type or Decimal64Type)
            {
                var outCol = _outputColumns![i];
                fields[i] = ArrowTypeMapper.GetField(outCol.Name, outCol.ClrType, isNullable: true, precision: null, scale: null);
            }
            else
            {
                fields[i] = f.IsNullable ? f : new Field(f.Name, f.DataType, nullable: true, f.Metadata);
            }
        }
        _outputBatchSchema = new Schema(fields, inputSchema.Metadata);
    }

    private int ExecuteWindowRowsIntoBuilders(
        Engine engine,
        CompiledWindowState state,
        ProducedColumn[] appenders)
    {
        var rowPool = state.EnsureRowPool(_buffer.Count);
        for (int i = 0; i < _buffer.Count; i++)
            rowPool[i].SetRow(_buffer[i]);

        var result = EvaluateWindow(engine, state.Function, state.RowWindow(_buffer.Count));
        return AppendResultArrayToBuilders(engine, result, appenders, state.ColJsKeys);
    }

    private const string UndefinedAdvice =
        "Each row object sets every column, null for an empty one: { ...rows[0], total: t } keeps the ones it does not name.";

    private int AppendResultArrayToBuilders(
        Engine engine,
        JsValue result,
        ProducedColumn[] appenders,
        JsString[] colJsKeys)
    {
        var script = _options.Script!.Trim();
        int emitted = 0;
        foreach (var item in _rows.Elements(engine, result, script))
        {
            var obj = _rows.Row(item, script);
            for (int c = 0; c < colJsKeys.Length; c++)
                JsValueConversion.AppendJsValueToBuilder(appenders[c], obj.Get(colJsKeys[c]), "--window-script", UndefinedAdvice);
            emitted++;
        }
        return emitted;
    }

    private static JsValue EvaluateWindow(Engine engine, JsValue fn, JsValue[] args)
    {
        try
        {
            return engine.CallAndSettle(fn, JsValue.Undefined, args);
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException($"Error evaluating window script: {ex.Message}", ex);
        }
    }

    private static object?[] MaterializeRow(Func<int, object?>[] readers, int rowIndex)
    {
        var row = new object?[readers.Length];
        for (int i = 0; i < row.Length; i++)
            row[i] = readers[i](rowIndex);
        return row;
    }

    private CompiledWindowState GetOrCreateState(Engine engine)
        => _engineCache.GetValue(engine, e => CreateState(e, JsScriptCompiler.CompilePrepared(e, "rows", _wrappedScript!)));

    private CompiledWindowState CreateState(Engine engine, JsValue fn)
    {
        var refErr = JsValueConversion.GetReferenceErrorConstructor(engine);
        var keys = _columnNames!.Select(JsString.Create).ToArray();
        return new CompiledWindowState(engine, fn, _columnNames!, keys, refErr);
    }

    private sealed class CompiledWindowState(
        Engine engine,
        JsValue function,
        string[] columnNames,
        JsString[] colJsKeys,
        Jint.Native.Error.ErrorConstructor refErrorCtor)
    {
        private readonly List<JsRowObjectInstance> _rowPool = new();
        private readonly List<ArrowRowObjectInstance> _arrowPool = new();
        private JsValue[] _rowViews = [];
        private JsValue[] _arrowViews = [];

        public JsValue Function { get; } = function;
        public JsString[] ColJsKeys { get; } = colJsKeys;

        public List<JsRowObjectInstance> EnsureRowPool(int size)
        {
            if (_rowPool.Count < size)
            {
                while (_rowPool.Count < size)
                    _rowPool.Add(new JsRowObjectInstance(engine, columnNames, columnNames.Length, refErrorCtor));
                _rowViews = GrowViews(_rowPool, _rowViews);
            }
            return _rowPool;
        }

        public List<ArrowRowObjectInstance> EnsureArrowPool(int size)
        {
            if (_arrowPool.Count < size)
            {
                while (_arrowPool.Count < size)
                    _arrowPool.Add(new ArrowRowObjectInstance(engine, columnNames, columnNames.Length, refErrorCtor));
                _arrowViews = GrowViews(_arrowPool, _arrowViews);
            }
            return _arrowPool;
        }

        private static JsValue[] GrowViews<TView>(List<TView> pool, JsValue[] existing) where TView : JsValue
        {
            var next = new JsValue[pool.Count];
            if (existing.Length > 0)
                System.Array.Copy(existing, next, existing.Length);
            for (int i = existing.Length; i < pool.Count; i++)
                next[i] = pool[i];
            return next;
        }

        /// <summary>
        /// The script's argument for a window of the first <paramref name="count"/> views of the row pool.
        /// The views are reused from window to window and the array is new each time: what a script puts
        /// in it, or sets on it, does not reach the next window.
        /// </summary>
        public JsValue[] RowWindow(int count) => WindowOf(_rowViews, count);

        /// <summary><see cref="RowWindow"/> over the views of the Arrow pool.</summary>
        public JsValue[] ArrowWindow(int count) => WindowOf(_arrowViews, count);

        private JsValue[] WindowOf(JsValue[] template, int count)
        {
            var copy = new JsValue[count];
            if (count > 0)
                System.Array.Copy(template, copy, count);

            // A JsArray stores into the array it is given, so it gets a fresh copy of the slice.
            return [new JsArray(engine, copy)];
        }
    }
}
