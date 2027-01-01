using System.Runtime.CompilerServices;
using Apache.Arrow;
using Jint;
using Jint.Native;
using Jint.Runtime;

namespace DtPipe.Transformers.Services;

/// <summary>
/// The scripts of a step, each a function of <paramref name="parameter"/>: <c>row</c>, or <c>rows</c> for a window. A script is
/// compiled when the step starts, so that one which does not parse stops the run before its first row, and again by each engine that
/// runs it: a function, and the views of the rows it reads, belong to one engine, and a step runs on the engine of each thread it
/// is given.
/// </summary>
internal sealed class StepScripts(IJsEngineProvider engines, string parameter)
{
    private readonly ConditionalWeakTable<Engine, Runner> _runners = new();
    private readonly List<string> _bodies = [];
    private string[] _columns = [];
    private int _inputColumns;

    /// <summary>
    /// Compiles one more script, and gives the text of its function. One that parses as a single expression is the value returned;
    /// any other is the statements of the body.
    /// </summary>
    public string Add(string script)
    {
        var engine = engines.GetEngine();
        var statements = script.Trim();
        var expression = statements.TrimEnd(';').Trim();
        var body = $"\"use strict\";\nreturn ({expression}\n);";
        if (expression.Length == 0 || !Parses(engine, body))
        {
            body = $"\"use strict\";\n{statements}";
            Compile(engine, body);
        }
        _bodies.Add(body);
        return $"function({parameter}) {{ {body} }}";
    }

    private bool Parses(Engine engine, string body)
    {
        try
        {
            Compile(engine, body);
            return true;
        }
        catch (JavaScriptException)
        {
            return false;
        }
    }

    // Through Function, which parses the text as the body of a function and nothing else: a script cannot close a wrapper around it
    // to declare something in the global scope.
    private JsValue Compile(Engine engine, string body)
        => engine.Intrinsics.Function.Construct([JsString.Create(parameter), JsString.Create(body)], engine.Intrinsics.Function);

    /// <summary>
    /// What a script may read: the first <paramref name="inputColumns"/> of <paramref name="columns"/> in a row of a batch, all of them in
    /// a row the step holds.
    /// </summary>
    public void SetColumns(string[] columns, int inputColumns) => (_columns, _inputColumns) = (columns, inputColumns);

    /// <summary>The scripts on the engine of this thread, over the rows of <paramref name="batch"/>, or over those the step holds alone.</summary>
    public Runner Over(RecordBatch? batch)
    {
        var runner = _runners.GetValue(engines.GetEngine(),
            engine => new Runner(engine, [.. _bodies.Select(body => Compile(engine, body))], _columns, _inputColumns));
        runner.Batch = batch;
        return runner;
    }

    /// <summary>
    /// The scripts on one engine, and the rows they are given. A view of a row moves to the next one rather than being made again: what a
    /// script is given reads its row until the next argument is asked for.
    /// </summary>
    public sealed class Runner(Engine engine, JsValue[] functions, string[] columns, int inputColumns)
    {
        private readonly List<ArrowRowObjectInstance> _batchRows = [];
        private readonly List<JsRowObjectInstance> _heldRows = [];
        private readonly JsValue[] _argument = new JsValue[1];

        public Engine Engine => engine;

        internal RecordBatch? Batch { get; set; }

        /// <summary>A row of the batch.</summary>
        public JsValue Row(int row) => BatchRow(0, row);

        /// <summary>A row the step holds, a value per column.</summary>
        public JsValue Row(object?[] row) => HeldRow(0, row);

        /// <summary>
        /// <paramref name="count"/> rows of the batch from <paramref name="first"/> on, in an array made for this window: what a script puts in
        /// it does not reach the next one.
        /// </summary>
        public JsValue Window(int first, int count)
        {
            var views = new JsValue[count];
            for (int i = 0; i < count; i++) views[i] = BatchRow(i, first + i);
            return new JsArray(engine, views);
        }

        /// <summary><see cref="Window(int, int)"/> over rows the step holds.</summary>
        public JsValue Window(List<object?[]> rows)
        {
            var views = new JsValue[rows.Count];
            for (int i = 0; i < views.Length; i++) views[i] = HeldRow(i, rows[i]);
            return new JsArray(engine, views);
        }

        /// <summary>What the script of this rank returns for <paramref name="argument"/>.</summary>
        public JsValue Run(int script, JsValue argument)
        {
            _argument[0] = argument;
            return engine.CallAndSettle(functions[script], JsValue.Undefined, _argument);
        }

        private ArrowRowObjectInstance BatchRow(int view, int row)
        {
            if (view == _batchRows.Count) _batchRows.Add(new ArrowRowObjectInstance(engine, columns, inputColumns));
            var moved = _batchRows[view];
            moved.BindBatch(Batch!);
            moved.SetRowIndex(row);
            return moved;
        }

        private JsRowObjectInstance HeldRow(int view, object?[] row)
        {
            if (view == _heldRows.Count) _heldRows.Add(new JsRowObjectInstance(engine, columns, columns.Length));
            var moved = _heldRows[view];
            moved.SetRow(row);
            return moved;
        }
    }
}
