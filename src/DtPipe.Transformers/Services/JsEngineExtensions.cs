using Jint;
using Jint.Native;
using Jint.Runtime;

namespace DtPipe.Transformers.Services;

internal static class JsEngineExtensions
{
    /// <summary>
    /// Calls <paramref name="function"/> and runs the promise reactions the call queued before it returns.
    /// The engine would keep them until its next evaluation, which would run them inside the next script's
    /// time limit: a script's own reaction is run, and fails, in its own call. A calculation refused on a number that
    /// JavaScript does not hold fails naming the columns the script read one from.
    /// </summary>
    public static JsValue CallAndSettle(this Engine engine, JsValue function, JsValue thisObject, JsValue[] arguments)
    {
        Exception? callException = null;
        try
        {
            return engine.Call(function, thisObject, arguments);
        }
        catch (JavaScriptException ex) when (JsValueConversion.IsRefusedNumber(ex))
        {
            callException = ex;
            throw new InvalidOperationException(JsValueConversion.ExplainRefusedNumber(ex, Rows(arguments)), ex);
        }
        catch (Exception ex)
        {
            callException = ex;
            throw;
        }
        finally
        {
            try
            {
                engine.Advanced.ProcessTasks();
            }
            catch (Exception) when (callException is not null and not JavaScriptException)
            {
                // Preserve a fatal engine constraint fault from Call rather than masking it.
            }
        }
    }

    // The argument is a row view, or an array of them for a window; a script may have put anything else in the array.
    private static IEnumerable<RowViewObject> Rows(JsValue[] arguments)
        => arguments.SelectMany(a => a is JsArray rows ? rows.ToArray() : [a]).OfType<RowViewObject>();
}
