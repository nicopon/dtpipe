using DtPipe.Core.Helpers;
using Jint;
using Jint.Native;
using Jint.Native.Object;
using Jint.Native.Symbol;
using Jint.Runtime.Descriptors;
using Jint.Runtime.Interop;
using JsTypes = Jint.Runtime.Types;

namespace DtPipe.Transformers.Services;

/// <summary>
/// A date or a time of day as a script reads it. It has the members of the .NET value (<c>row.d.Year</c>,
/// <c>row.d.ToString('dd/MM/yyyy')</c>), and its text is the one every step writes (<see cref="ValueText"/>), wherever
/// JavaScript asks for one: a comparison with a text, a template, <c>String(…)</c>, <c>join</c>, and
/// <c>row.d.ToString()</c>, in either case, when it names no format. That text orders as the value does, so
/// <c>row.d &gt; '2024-01-01'</c> compares dates. Two of them are equal when their values are.
/// </summary>
/// <remarks>
/// The object Jint wraps a value in answers those questions from .NET's own text, months first and seconds dropped, and
/// it is asked under several names, so a changed prototype or a converted value leaves some of them wrong.
/// </remarks>
internal sealed class JsTemporalValue : ObjectInstance
{
    private static readonly JsString TextMember = JsString.Create("toString");
    private static readonly JsString DotNetTextMember = JsString.Create("ToString");

    private readonly object _value;
    private readonly ObjectInstance _members;

    private JsTemporalValue(Engine engine, object value) : base(engine)
    {
        _value = value;
        _members = ObjectWrapper.Create(engine, value);
        Prototype = _members.Prototype;
        PreventExtensions();
    }

    /// <summary>The object a script receives for a .NET value: this one for a date or a time of day, Jint's own for any other.</summary>
    public static ObjectInstance Wrap(Engine engine, object value, Type? type)
        => value is DateOnly or TimeOnly ? new JsTemporalValue(engine, value) : ObjectWrapper.Create(engine, value, type);

    public override object ToObject() => _value;

    public override bool Equals(JsValue? other) => other is JsTemporalValue temporal && temporal._value.Equals(_value);

    public override int GetHashCode() => _value.GetHashCode();

    protected override bool IsLooselyEqual(JsValue value) => value is JsTemporalValue ? Equals(value) : base.IsLooselyEqual(value);

    // A function of its own at each read: one kept on the engine would outlive the call, and a script could leave state on it.
    public override JsValue Get(JsValue property, JsValue receiver)
    {
        if (property == GlobalSymbolRegistry.ToPrimitive) return new ClrFunction(Engine, "toString", (_, _) => Text());
        if (!property.Equals(TextMember) && !property.Equals(DotNetTextMember)) return _members.Get(property, _members);
        return new ClrFunction(Engine, "toString", (_, format) =>
            format.Length == 0 ? Text() : Engine.Invoke(_members.Get(DotNetTextMember, _members), _members, [.. format]));
    }

    private JsString Text() => JsString.Create(ValueText.Of(_value)!);

    public override PropertyDescriptor GetOwnProperty(JsValue property) => _members.GetOwnProperty(property);

    public override IEnumerable<KeyValuePair<JsValue, PropertyDescriptor>> GetOwnProperties() => _members.GetOwnProperties();

    public override List<JsValue> GetOwnPropertyKeys(JsTypes types = JsTypes.String | JsTypes.Symbol) => _members.GetOwnPropertyKeys(types);
}
