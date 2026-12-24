using DtPipe.Core.Helpers;
using Jint;
using Jint.Native;
using Jint.Native.Object;
using Jint.Native.Symbol;
using Jint.Runtime;
using Jint.Runtime.Interop;

namespace DtPipe.Transformers.Services;

/// <summary>
/// A decimal with digits a JavaScript number does not keep, as a script reads it. It goes back as the decimal it is, its
/// text and its JSON hold every digit, and two of them are equal when their values are. Whatever asks it for a number, a
/// calculation as a comparison, is refused: JavaScript asks both the same question, so neither can be answered alone.
/// </summary>
internal sealed class JsWideDecimal : ObjectInstance
{
    public const string Refusal = "A decimal with more digits than a JavaScript number keeps enters no calculation and no comparison";

    private readonly decimal _value;

    public JsWideDecimal(Engine engine, decimal value) : base(engine)
    {
        _value = value;
        PreventExtensions();
    }

    public override object ToObject() => _value;

    public override bool Equals(JsValue? other) => other is JsWideDecimal wide && wide._value == _value;

    public override int GetHashCode() => _value.GetHashCode();

    protected override bool IsLooselyEqual(JsValue value) => value is JsWideDecimal ? Equals(value) : base.IsLooselyEqual(value);

    // A function of its own at each read, as in JsTemporalValue: a script could leave state on one the engine kept.
    public override JsValue Get(JsValue property, JsValue receiver)
    {
        if (property == GlobalSymbolRegistry.ToPrimitive)
            return new ClrFunction(Engine, "toPrimitive", (_, hint) => hint is [JsString text] && text.AsString() == "string" ? Text() : throw Refused());

        if (!property.IsString()) return base.Get(property, receiver);
        return property.AsString() switch
        {
            "toString" => new ClrFunction(Engine, "toString", (_, _) => Text()),
            "toJSON" => new ClrFunction(Engine, "toJSON", (_, _) => Engine.Invoke(Engine.GetValue("JSON").AsObject().Get("rawJSON"), Text())),
            // valueOf, toFixed, toPrecision… read the number.
            _ when Engine.GetValue("Number").AsObject().Get("prototype").AsObject().HasOwnProperty(property) => throw Refused(),
            _ => base.Get(property, receiver)
        };
    }

    private JsString Text() => JsString.Create(ValueText.Of(_value)!);

    private JavaScriptException Refused() => new(Engine.Intrinsics.TypeError, Refusal);
}
