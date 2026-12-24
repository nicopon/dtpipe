using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using Jint;
using Jint.Native;
using Jint.Native.Error;
using Jint.Native.Object;
using Jint.Runtime;
using Jint.Runtime.Interop;
using JsTypes = Jint.Runtime.Types;

namespace DtPipe.Transformers.Services;

/// <summary>
/// The one boundary between a cell and a script: what a script receives (<see cref="ClrToJsValue"/>) and what it hands
/// back (<see cref="JsValueToClr"/>), whatever the step, the row view or the depth in a struct or a list. A value handed
/// back as it came is the value received, digit for digit, and none becomes a number that is not it:
/// <list type="bullet">
/// <item>a whole number past <see cref="MaxSafeInteger"/> is a <c>BigInt</c>: it computes and compares exactly, and the
/// engine refuses to mix it with a number;</item>
/// <item>a decimal whose digits a number does not keep is a <see cref="JsWideDecimal"/>, which no calculation reads;</item>
/// <item>a timestamp is a <c>Date</c>, which stops at the millisecond and carries the rest (<see cref="JsDateRest"/>).</item>
/// </list>
/// </summary>
internal static class JsValueConversion
{
    /// <summary><c>Number.MAX_SAFE_INTEGER</c>: past it two whole numbers share one JavaScript number.</summary>
    private const long MaxSafeInteger = (1L << 53) - 1;

    /// <summary>Deeper than any Arrow column nests, and reached at once by an object that holds itself.</summary>
    private const int MaxDepth = 64;

    private static readonly ConditionalWeakTable<Engine, ErrorConstructor> RefErrorCache = new();

    public static ErrorConstructor GetReferenceErrorConstructor(Engine engine)
        => RefErrorCache.GetValue(engine, static e => (ErrorConstructor)e.GetValue("ReferenceError"));

    public static JsValue ClrToJsValue(Engine engine, object? val) => val switch
    {
        null or DBNull => JsValue.Null,
        double d => JsNumber.Create(d),
        int i => JsNumber.Create(i),
        long l => Whole(l),
        float f => JsNumber.Create(f),
        decimal m => Decimal(engine, m),
        short s => JsNumber.Create(s),
        ushort us => JsNumber.Create(us),
        sbyte sb => JsNumber.Create(sb),
        byte b => JsNumber.Create(b),
        uint ui => JsNumber.Create((double)ui),
        ulong ul => Whole(ul),
        Int128 n => Whole(n),
        UInt128 u => Whole(u),
        BigInteger n => Whole(n),
        string str => JsString.Create(str),
        bool flag => flag ? JsBoolean.True : JsBoolean.False,
        DateTime moment => JsDateRest.Date(engine, moment),
        DateTimeOffset instant => JsDateRest.Date(engine, instant.UtcDateTime),
        _ => JsValue.FromObject(engine, val)
    };

    public static JsValue Whole(long n) => n is >= -MaxSafeInteger and <= MaxSafeInteger ? JsNumber.Create(n) : new JsBigInt(n);

    public static JsValue Whole(ulong n) => n <= MaxSafeInteger ? JsNumber.Create((long)n) : new JsBigInt(n);

    private static JsValue Whole(BigInteger n)
        => n >= -MaxSafeInteger && n <= MaxSafeInteger ? JsNumber.Create((long)n) : new JsBigInt(n);

    public static JsValue Decimal(Engine engine, decimal m)
    {
        if (decimal.IsInteger(m)) return decimal.Abs(m) <= MaxSafeInteger ? JsNumber.Create((long)m) : new JsBigInt((BigInteger)m);
        return TryNumber(m, out var number) ? JsNumber.Create(number) : new JsWideDecimal(engine, m);
    }

    /// <summary>
    /// The number nearest to <paramref name="m"/>, which is no whole number, when the decimal <see cref="ProducedValue"/>
    /// makes of that number is <paramref name="m"/> again.
    /// </summary>
    private static bool TryNumber(decimal m, out double number)
    {
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(m, bits);
        var unscaled = new UInt128((uint)bits[2], ((ulong)(uint)bits[1] << 32) | (uint)bits[0]);
        var scale = (bits[3] >> 16) & 0xFF;

        // A double's shortest spelling writes seventeen digits at most.
        ulong excess = 1;
        for (; unscaled >= (UInt128)100_000_000_000_000_000UL * excess; scale--) excess *= 10;
        var (kept, lost) = excess == 1 ? (unscaled, UInt128.Zero) : UInt128.DivRem(unscaled, excess);
        number = 0;
        if (lost != UInt128.Zero) return false;

        var digits = (ulong)kept;
        for (; digits % 10 == 0; scale--) digits /= 10;

        // One division of two exact doubles is the nearest double. A cast of the decimal is not: it divides an unscaled
        // value that a double may already have rounded, so 2363.000000000000000000 lands beside 2363.
        var exact = digits <= MaxSafeInteger && scale < PowersOfTen.Length;
        number = exact
            ? (decimal.IsNegative(m) ? -(double)digits : digits) / PowersOfTen[scale]
            : double.Parse(m.ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture);

        // Every double gives fifteen digits back.
        return digits < 1_000_000_000_000_000UL || (ProducedValue.TryShortest(number, out var back) && back == m);
    }

    /// <summary>The powers of ten a double holds exactly.</summary>
    private static readonly double[] PowersOfTen =
    [
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11,
        1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
    ];

    /// <summary>Whether <paramref name="value"/> is a number a script received as something else than a JavaScript number.</summary>
    public static bool IsWideNumber(JsValue value) => value is JsBigInt or JsWideDecimal;

    /// <summary>
    /// Whether the engine, or a <see cref="JsWideDecimal"/>, refused to compute on a wide number. The engine raises a
    /// plain <c>TypeError</c>, so its wording is the only handle.
    /// </summary>
    public static bool IsRefusedNumber(JavaScriptException ex)
        => ex.Message.Contains("BigInt", StringComparison.Ordinal) || ex.Message == JsWideDecimal.Refusal;

    /// <summary>
    /// The message of a calculation refused on a wide number (<see cref="IsRefusedNumber"/>): the columns of
    /// <paramref name="rows"/> the script read one from, and what to write instead.
    /// </summary>
    public static string ExplainRefusedNumber(JavaScriptException ex, IEnumerable<RowViewObject> rows)
    {
        var isDecimal = ex.Message == JsWideDecimal.Refusal;
        var columns = rows.SelectMany(row => row.WideNumbers)
            .Where(read => read.Value is JsWideDecimal == isDecimal)
            .Select(read => $"'{read.Key}'").Distinct(StringComparer.Ordinal).ToArray();

        var where = columns.Length == 0 ? "" : $" Read from {(columns.Length == 1 ? "column" : "columns")} {string.Join(", ", columns)}.";
        return isDecimal
            ? $"{ex.Message}.{where} parseFloat(…) takes the nearest number."
            : $"{ex.Message}. A whole number past {MaxSafeInteger} is a BigInt to a script.{where} "
              + "parseFloat(…) takes the nearest number, and BigInt(…) around each operand computes exactly.";
    }

    public static object? JsValueToClr(JsValue val) => ToClr(val, 0);

    private static object? ToClr(JsValue val, int depth)
    {
        if (val.IsUndefined() || val.IsNull())
            return null;

        if (depth > MaxDepth)
            throw new InvalidOperationException($"the script returned an object that holds itself, or nests more than {MaxDepth} levels.");

        return val.Type switch
        {
            JsTypes.Number => val.AsNumber(),
            JsTypes.String => val.AsString(),
            JsTypes.Boolean => val.AsBoolean(),
            _ => val switch
            {
                JsDate date => JsDateRest.ToDateTime(date),
                JsArray items => Elements(items, depth),
                JsObject or RowViewObject => Members((ObjectInstance)val, depth),
                _ => val.ToObject()
            }
        };
    }

    // Apart from ToClr, whose every call would pay for what the lambda captures.
    private static object?[] Elements(JsArray items, int depth) => items.Select(item => ToClr(item, depth + 1)).ToArray();

    private static Dictionary<string, object?> Members(ObjectInstance record, int depth)
    {
        var members = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var (key, member) in record.GetOwnProperties())
        {
            if (member.Enumerable && key.IsString())
                members[key.AsString()] = ToClr(record.Get(key), depth + 1);
        }
        return members;
    }

    /// <summary>
    /// Appends what a script gives a column, under <see cref="ProducedValue"/>'s table: the one rule of every step that
    /// writes a script's cell. Null is a value a script may mean. Undefined is the absence of one, a misspelt property
    /// most often: written as null it would empty the column without a trace, so it stops the run.
    /// </summary>
    /// <param name="column">The column the value lands in.</param>
    /// <param name="val">The value the script gives it.</param>
    /// <param name="source">What returned the value, to open the message of the refusal.</param>
    /// <param name="advice">What to write instead, to end it.</param>
    /// <exception cref="InvalidOperationException"><paramref name="val"/> is undefined; the message names the column.</exception>
    public static void AppendJsValueToBuilder(ProducedColumn column, JsValue val, string source, string advice)
    {
        if (val.IsUndefined())
            throw new InvalidOperationException($"{source} returned undefined for column '{column.Field.Name}'. {advice}");

        column.Append(JsValueToClr(val));
    }

    /// <summary>
    /// The same boundary for the values Jint converts itself: a member of a struct, an element of a list, what a .NET
    /// member returns.
    /// </summary>
    public sealed class Nested : IObjectConverter
    {
        public static readonly Type[] HandledTypes =
            [typeof(long), typeof(ulong), typeof(decimal), typeof(Int128), typeof(UInt128), typeof(DateTime), typeof(DateTimeOffset)];

        public bool TryConvert(Engine engine, object value, [NotNullWhen(true)] out JsValue? result)
        {
            result = value is long or ulong or decimal or Int128 or UInt128 or DateTime or DateTimeOffset
                ? ClrToJsValue(engine, value)
                : null;
            return result is not null;
        }
    }
}
