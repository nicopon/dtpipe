using System.Runtime.InteropServices;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Services;
using Jint;
using Jint.Native;
using Jint.Native.Object;
using Jint.Runtime;

namespace DtPipe.Transformers.Arrow.Filter;

/// <summary>Keeps the rows for which every script of <c>--filter</c> returns true.</summary>
public class FilterDataTransformer(FilterOptions options, IJsEngineProvider jsEngineProvider) : BaseColumnarTransformer, IRequiresOptions<FilterOptions>
{
    private readonly string[] _filters = options.Filters ?? [];
    private StepScripts? _scripts;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(
        IReadOnlyList<PipeColumnInfo> sourceColumns,
        CancellationToken cancellationToken = default)
    {
        if (_filters.Length == 0) return new(sourceColumns);

        _scripts = new StepScripts(jsEngineProvider, "row");
        foreach (var filter in _filters) _scripts.Add(filter);
        _scripts.SetColumns([.. sourceColumns.Select(c => c.Name)], sourceColumns.Count);
        return new(sourceColumns);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_scripts is null || batch.Length == 0) return new(batch);

        var scripts = _scripts.Over(batch);
        var kept = new List<int>(batch.Length);
        for (int i = 0; i < batch.Length; i++)
        {
            // A row's filters run together: the view moves once per row, so a filter reads what the one before wrote to 'row', and
            // a row that one drops reaches no later filter.
            var row = scripts.Row(i);
            int filter = 0;
            while (filter < _filters.Length && Matches(scripts, filter, row)) filter++;
            if (filter == _filters.Length) kept.Add(i);
        }

        if (kept.Count == batch.Length) return new(batch);
        return new(kept.Count == 0 ? null : ArrowTake.Take(batch, CollectionsMarshal.AsSpan(kept)));
    }

    /// <summary>
    /// Whether the filter keeps the row. A null or undefined value used as an object is "no match", on purpose; any other error of
    /// the script, a timeout or a memory limit included, fails the run naming the filter.
    /// </summary>
    private bool Matches(StepScripts.Runner scripts, int filter, JsValue row)
    {
        try
        {
            var result = scripts.Run(filter, row);
            return result.IsBoolean() && result.AsBoolean();
        }
        catch (JavaScriptException jsEx) when (IsNullPropertyRead(jsEx))
        {
            return false;
        }
        catch (Exception ex)
        {
            var advice = ex is JavaScriptException jsEx && IsMissingColumn(jsEx) ? ". A filter reads its columns off 'row' — write row.<column>." : "";
            throw new InvalidOperationException($"Error evaluating filter '{_filters[filter]}': {ex.Message}{advice}", ex);
        }
    }

    /// <summary>
    /// A column absent from the schema and a property read on a null value are different failures,
    /// and the filter must not answer both with "no match".
    /// </summary>
    private static bool IsMissingColumn(JavaScriptException ex) =>
        ex.Error is ObjectInstance error && error.Get("name").ToString() == "ReferenceError";

    /// <summary>
    /// A null or undefined value used as an object. The engine raises it as a plain TypeError with no
    /// structured kind, so its wording is the only handle: <c>Cannot read properties of null (reading 'x')</c>
    /// for a property, <c>Cannot read property 'x' of null</c> for a method call, <c>Cannot convert undefined
    /// or null to object</c> for a destructuring, a spread, an iteration or <c>Object.keys</c>, and
    /// <c>Cannot use 'in' operator to search for 'x' in null</c> for <c>in</c>. The tests of each form break
    /// if a newer engine words them otherwise. The wording cannot tell a null column from a null the script
    /// made itself: both are "no match".
    /// </summary>
    private static bool IsNullPropertyRead(JavaScriptException ex)
    {
        if (ex.Error is not ObjectInstance error || error.Get("name").ToString() != "TypeError")
            return false;

        var message = error.Get("message").ToString();
        if (message.StartsWith("Cannot read propert", StringComparison.Ordinal))
            return message.Contains(" of null", StringComparison.Ordinal) || message.Contains(" of undefined", StringComparison.Ordinal);

        return message == "Cannot convert undefined or null to object"
            || (message.StartsWith("Cannot use 'in' operator to search for ", StringComparison.Ordinal)
                && (message.EndsWith(" in null", StringComparison.Ordinal) || message.EndsWith(" in undefined", StringComparison.Ordinal)));
    }
}
