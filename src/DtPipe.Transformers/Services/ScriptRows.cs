using System.Collections;
using Jint;
using Jint.Native;
using Jint.Native.Object;
using Jint.Runtime.Interop;
using JsTypes = Jint.Runtime.Types;

namespace DtPipe.Transformers.Services;

/// <summary>
/// The rows a script hands back, for the steps that write rows of their own (<c>--expand</c>, <c>--window-script</c>): an
/// array of row objects, or the run stops, so that no row leaves the pipeline without a word. An empty array writes none.
/// A key a row sets that no column carries is dropped, and said once.
/// </summary>
/// <param name="step">The flag that ran the script, to open every message.</param>
/// <param name="rowAdvice">What to return instead of an element that is no object.</param>
/// <param name="keepAdvice">How to keep a key no column carries, given the key.</param>
internal sealed class ScriptRows(string step, string rowAdvice, Func<string, string> keepAdvice)
{
    private readonly HashSet<string> _reportedKeys = new(StringComparer.OrdinalIgnoreCase);
    private HashSet<string> _columns = [];
    private List<JsValue>? _lastKeys;

    /// <summary>The columns a row object may set.</summary>
    public void SetColumns(IEnumerable<string> columns) => _columns = new HashSet<string>(columns, StringComparer.OrdinalIgnoreCase);

    /// <summary>The elements of what <paramref name="script"/> returned, each of them to be read by <see cref="Row"/>.</summary>
    /// <exception cref="InvalidOperationException">The script returned no array.</exception>
    public IEnumerable<JsValue> Elements(Engine engine, JsValue result, string script)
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

    /// <summary>The row object <paramref name="element"/> is.</summary>
    /// <exception cref="InvalidOperationException">The element is no object.</exception>
    public ObjectInstance Row(JsValue element, string script)
    {
        if (!element.IsObject())
            throw Refusal(script, $"an element of the array is {Describe(element)}. {rowAdvice}");

        var row = element.AsObject();
        ReportKeysWithNoColumn(row, script);
        return row;
    }

    /// <summary><paramref name="script"/> as a message quotes it.</summary>
    public static string Quote(string script)
        => script.Length <= 60 ? $"'{script}'" : $"'{script[..57]}...'";

    private InvalidOperationException Refusal(string script, string what)
        => new($"{step} expects {Quote(script)} to return an array of row objects, but {what}");

    /// <summary>
    /// A key the output schema does not carry is dropped: the schema is fixed before the first row, so there is nowhere to
    /// put it. Say it once per key rather than per row — the run stays valid, but nothing disappears without a word.
    /// </summary>
    private void ReportKeysWithNoColumn(ObjectInstance row, string script)
    {
        if (row is IRowObjectView { HasOverrides: false })
            return;

        // GetOwnProperties would build a key and a pair for every cell of every row.
        var keys = row.GetOwnPropertyKeys(JsTypes.String);
        if (IsShapeOfLastRow(keys))
            return;
        _lastKeys = keys;

        foreach (var name in keys)
        {
            var key = name.ToString();
            if (_columns.Contains(key)) continue;
            if (!_reportedKeys.Add(key)) continue;

            Console.Error.WriteLine(
                $"[dtpipe] Warning: {step} {Quote(script)} sets '{key}', which is not a column of the output, so it is "
              + $"dropped. {keepAdvice(key)}");
        }
    }

    // The rows of one script mostly hold the same keys, and the engine hands out one instance for a name it holds: the
    // references tell it without a lookup by name. A key that is another instance only has the row read again.
    private bool IsShapeOfLastRow(List<JsValue> keys)
    {
        if (_lastKeys is null || _lastKeys.Count != keys.Count)
            return false;
        for (var i = 0; i < keys.Count; i++)
        {
            if (!ReferenceEquals(keys[i], _lastKeys[i]))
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
