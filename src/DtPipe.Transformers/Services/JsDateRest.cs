using Jint;
using Jint.Native;
using Jint.Runtime.Descriptors;

namespace DtPipe.Transformers.Services;

/// <summary>
/// What a timestamp holds under the millisecond, where a JavaScript <c>Date</c> stops. The <c>Date</c> a script receives
/// carries it, and gives it back as long as it stands on the same millisecond: one a script moved, or made from another,
/// is what the script computed, to the millisecond.
/// </summary>
internal static class JsDateRest
{
    // A symbol no script holds. Jint makes one through an engine only.
    private static readonly JsValue Key = new Engine().Evaluate("Symbol('under the millisecond')");

    private sealed class Rest(double milliseconds, long ticks) : PropertyDescriptor(JsValue.Undefined, PropertyFlag.AllForbidden)
    {
        public double Milliseconds { get; } = milliseconds;
        public long Ticks { get; } = ticks;
    }

    /// <summary>The <c>Date</c> of a wall clock or of a UTC instant.</summary>
    public static JsDate Date(Engine engine, DateTime value)
    {
        if (value.Kind == DateTimeKind.Local) value = value.ToUniversalTime();
        var date = new JsDate(engine, value);
        if (value.Ticks % TimeSpan.TicksPerMillisecond != 0)
            date.FastSetProperty(Key, new Rest(date.DateValue, value.Ticks - date.ToDateTime().Ticks));
        return date;
    }

    public static DateTime ToDateTime(JsDate date)
        => date.GetOwnProperty(Key) is Rest rest && rest.Milliseconds == date.DateValue
            ? date.ToDateTime().AddTicks(rest.Ticks)
            : date.ToDateTime();
}
