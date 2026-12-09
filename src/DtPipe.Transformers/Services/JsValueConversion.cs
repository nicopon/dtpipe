using System.Runtime.CompilerServices;
using Jint;
using Jint.Native;
using Jint.Native.Error;
using JsTypes = Jint.Runtime.Types;

namespace DtPipe.Transformers.Services;

internal static class JsValueConversion
{
    private static readonly ConditionalWeakTable<Engine, ErrorConstructor> RefErrorCache = new();

    public static ErrorConstructor GetReferenceErrorConstructor(Engine engine)
        => RefErrorCache.GetValue(engine, static e => (ErrorConstructor)e.GetValue("ReferenceError"));

    public static JsValue ClrToJsValue(Engine engine, object? val) => val switch
    {
        null or DBNull => JsValue.Null,
        double d => JsNumber.Create(d),
        int i => JsNumber.Create(i),
        long l => JsNumber.Create(l),
        float f => JsNumber.Create(f),
        decimal m => JsNumber.Create(m),
        short s => JsNumber.Create(s),
        ushort us => JsNumber.Create(us),
        sbyte sb => JsNumber.Create(sb),
        byte b => JsNumber.Create(b),
        uint ui => JsNumber.Create((double)ui),
        ulong ul => JsNumber.Create((double)ul),
        string str => JsString.Create(str),
        bool flag => flag ? JsBoolean.True : JsBoolean.False,
        _ => JsValue.FromObject(engine, val)
    };

    public static object? JsValueToClr(JsValue val)
    {
        if (val.IsUndefined() || val.IsNull())
            return null;

        return val.Type switch
        {
            JsTypes.Number => val.AsNumber(),
            JsTypes.String => val.AsString(),
            JsTypes.Boolean => val.AsBoolean(),
            _ => val.ToObject()
        };
    }

    /// <summary>
    /// Appends a script's result to its column: null for null or undefined, else the value under
    /// <see cref="ProducedValue"/>'s table, which the row path applies too, so both paths write one cell.
    /// </summary>
    public static void AppendJsValueToBuilder(ProducedColumn column, JsValue val)
    {
        if (val.IsUndefined() || val.IsNull())
        {
            column.AppendNull();
            return;
        }

        column.Append(JsValueToClr(val));
    }

    /// <summary>A script's result as the row path hands it on: converted to its column by <paramref name="convert"/>.</summary>
    public static object? JsValueToColumn(JsValue val, Func<object, object> convert)
        => JsValueToClr(val) is { } value ? convert(value) : null;
}
