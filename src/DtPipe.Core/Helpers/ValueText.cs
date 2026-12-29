using System.Collections;
using System.Globalization;

namespace DtPipe.Core.Helpers;

/// <summary>
/// The text of a value: the one a database writer puts in a text column and a transformer in a text it builds. .NET's own
/// <c>ToString()</c> spells a date month first and drops the seconds of a time of day, so no step calls it on a cell.
/// </summary>
public static class ValueText
{
    /// <summary>
    /// The text of <paramref name="value"/>, whatever the culture and the zone of the machine: a date <c>2024-03-01</c>, a
    /// time of day <c>10:11:12.5</c>, a timestamp <c>2024-03-01 10:11:12.123456</c>, an instant the same with its offset
    /// <c>+00:00</c>, each with the digits of a second it has and no trailing zero; a boolean <c>True</c> or <c>False</c>;
    /// any other value as .NET spells it in the invariant culture. Null for a value that has none (<see cref="HasNone(object)"/>).
    /// </summary>
    public static string? Of(object value) => value switch
    {
        string text => text,
        DateOnly date => date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        TimeOnly time => time.ToString("HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture),
        DateTime moment => moment.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture),
        DateTimeOffset instant => instant.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFFzzz", CultureInfo.InvariantCulture),
        _ when HasNone(value) => null,
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString()
    };

    /// <summary>
    /// Whether <paramref name="value"/> has no text: bytes, a list or a struct, whose <c>ToString()</c> is the name of its
    /// type. A text is a sequence of chars to .NET, and is one. Every step that writes a value as text refuses these by
    /// this one rule.
    /// </summary>
    public static bool HasNone(object value) => HasNone(value.GetType());

    /// <summary><see cref="HasNone(object)"/> for every value of <paramref name="type"/>.</summary>
    public static bool HasNone(Type type) => type != typeof(string) && typeof(IEnumerable).IsAssignableFrom(type);
}
