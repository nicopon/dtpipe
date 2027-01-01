using System.Collections;
using DtPipe.Core.Helpers;
using Jint;
using Jint.Native;
using Jint.Native.Object;
using Jint.Runtime.Interop;
using JsTypes = Jint.Runtime.Types;

namespace DtPipe.Transformers.Services;

/// <summary>
/// The rows a script hands back, for the steps that write rows of their own (<c>--expand</c>, <c>--window-script</c>): an
/// array of row objects, or the run stops, so that no row leaves the pipeline without a word. An empty array writes none.
/// A key a row sets that no column carries is dropped, and said once. One that differs from a column's name by case alone is
/// that column, and a row that sets both is refused: the spread of a row keeps the old value under the column's own name.
/// </summary>
/// <param name="step">The flag that ran the script, to open every message.</param>
/// <param name="rowAdvice">What to return instead of an element that is no object.</param>
/// <param name="undefinedAdvice">What to write in place of an undefined cell.</param>
/// <param name="keepAdvice">How to keep a key no column carries, given the key.</param>
internal sealed class ScriptRows(string step, string rowAdvice, string undefinedAdvice, Func<string, string> keepAdvice)
{
    private readonly HashSet<string> _reportedKeys = new(StringComparer.OrdinalIgnoreCase);
    private IReadOnlyList<string> _columnNames = [];
    private ColumnsByName<int> _columns = new();
    private JsValue[] _ownKeys = [];

    // The key each column is read by: in the row read last, and in the last rows of one shape.
    private JsValue[] _keys = [];
    private JsValue[] _shapeKeys = [];
    private List<JsValue>? _shape;

    /// <summary>The columns a row object may set.</summary>
    public void SetColumns(IReadOnlyList<string> columns)
    {
        _columnNames = columns;
        _columns = new ColumnsByName<int>();
        for (var i = 0; i < columns.Count; i++) _columns.Add(columns[i], i);
        _keys = _ownKeys = [.. columns.Select(JsString.Create)];
        _shape = null;
    }

    /// <summary>
    /// The rows <paramref name="script"/> returned, each to be read by <see cref="Cell"/> before the next one is asked for.
    /// </summary>
    /// <exception cref="InvalidOperationException">The script returned no array, or an element of it is no object.</exception>
    public IEnumerable<ObjectInstance> Read(Engine engine, JsValue result, string script)
    {
        foreach (var element in Elements(engine, result, script))
        {
            if (!element.IsObject())
                throw Refusal(script, $"an element of the array is {Describe(element)}. {rowAdvice}");

            var row = element.AsObject();
            _keys = KeysOf(row, script);
            yield return row;
        }
    }

    /// <summary>What <paramref name="row"/>, the last one <see cref="Read"/> gave, holds for the column of this rank.</summary>
    public JsValue Cell(ObjectInstance row, int column) => row.Get(_keys[column]);

    /// <summary>Writes the rows <paramref name="script"/> returned into <paramref name="columns"/>, and gives their number.</summary>
    public int Write(Engine engine, JsValue result, string script, ProducedColumn[] columns)
    {
        int written = 0;
        foreach (var row in Read(engine, result, script))
        {
            for (int c = 0; c < columns.Length; c++)
                JsValueConversion.AppendJsValueToBuilder(columns[c], Cell(row, c), step, undefinedAdvice);
            written++;
        }
        return written;
    }

    private IEnumerable<JsValue> Elements(Engine engine, JsValue result, string script)
    {
        if (result.IsArray())
            return result.AsArray();

        // A list a cell holds reaches a script as a wrapped .NET sequence, a struct or a map as a wrapped dictionary. Only
        // the wrapper is judged: a plain object, a Set or a Map converts to a dictionary too, which would read as a sequence.
        if (result is IObjectWrapper { Target: IEnumerable list and not (string or IDictionary) })
            return list.Cast<object?>().Select(o => JsValue.FromObject(engine, o)).ToList();

        var advice = result.Type switch
        {
            JsTypes.Undefined => " A body with statements needs an explicit 'return', and [] writes no row.",
            JsTypes.Null => " [] writes no row.",
            _ => ""
        };
        throw Refusal(script, $"it returned {Describe(result)}.{advice}");
    }

    /// <summary><paramref name="script"/> as a message quotes it.</summary>
    public static string Quote(string script)
        => script.Length <= 60 ? $"'{script}'" : $"'{script[..57]}...'";

    private InvalidOperationException Refusal(string script, string what)
        => new($"{step} expects {Quote(script)} to return an array of row objects, but {what}");

    /// <summary>
    /// The key of each column in <paramref name="row"/>. A key the output schema does not carry is dropped: the schema is fixed
    /// before the first row, so there is nowhere to put it. Say it once per key rather than per row — the run stays valid, but
    /// nothing disappears without a word.
    /// </summary>
    private JsValue[] KeysOf(ObjectInstance row, string script)
    {
        if (row is IRowObjectView { HasOverrides: false })
            return _ownKeys;

        // GetOwnProperties would build a key and a pair for every cell of every row.
        var keys = row.GetOwnPropertyKeys(JsTypes.String);
        if (IsShapeOfLastRow(keys))
            return _shapeKeys;

        var given = new JsValue?[_columnNames.Count];
        foreach (var name in keys)
        {
            var key = name.ToString();
            var named = _columns.Named(key);
            if (named.Count > 0)
            {
                var spelled = _columnNames[named[0]] == key;
                if (named.Count > 1 && !spelled)
                    throw new InvalidOperationException(
                        $"{step} {Quote(script)} sets '{key}', which differs by case alone from several columns "
                      + $"({string.Join(", ", named.Select(c => $"'{_columnNames[c]}'"))}). Spell it as one of them.");

                foreach (var column in named)
                {
                    if (given[column] is { } other)
                        throw new InvalidOperationException(
                            $"{step} {Quote(script)} returns a row that sets both '{other}' and '{key}', which differ by case alone, so both are "
                          + $"column '{_columnNames[column]}'. Set it once, as '{_columnNames[column]}'.");
                    given[column] = name;
                }
                continue;
            }
            if (!_reportedKeys.Add(key)) continue;

            Console.Error.WriteLine(
                $"[dtpipe] Warning: {step} {Quote(script)} sets '{key}', which is not a column of the output, so it is "
              + $"dropped. {keepAdvice(key)}");
        }

        _shape = keys;
        return _shapeKeys = [.. given.Select((key, column) => key ?? _ownKeys[column])];
    }

    // The rows of one script mostly hold the same keys, and the engine hands out one instance for a name it holds: the
    // references tell it without a lookup by name. A key that is another instance only has the row read again.
    private bool IsShapeOfLastRow(List<JsValue> keys)
    {
        if (_shape is null || _shape.Count != keys.Count)
            return false;
        for (var i = 0; i < keys.Count; i++)
        {
            if (!ReferenceEquals(keys[i], _shape[i]))
                return false;
        }
        return true;
    }

    private static string Describe(JsValue value) => value.Type switch
    {
        JsTypes.String => "a string",
        JsTypes.Number => "a number",
        JsTypes.Boolean => "a boolean",
        JsTypes.Undefined => "undefined",
        JsTypes.Null => "null",
        JsTypes.Object => "a single object",
        _ => "a value of another kind"
    };
}
