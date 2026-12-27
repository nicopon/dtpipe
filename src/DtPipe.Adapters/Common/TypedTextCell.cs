using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;

namespace DtPipe.Adapters.Common;

/// <summary>
/// How a text reader reads a cell of a column it was given a type for (<c>--column-types</c>,
/// <c>--auto-column-types</c>): an empty cell is null, a text the column's parser reads is its value,
/// and any other text, blank included, stops the run naming the column, the type and where the cell
/// stands. One parser per type serves every text reader, so an unread cell is never written as null by
/// one of them; a format that accepts other spellings of a type keeps its parser of that type alone.
/// </summary>
internal static class TypedTextCell
{
    /// <summary>What a column's parser returns for a text it does not read. Never leaves the reader.</summary>
    internal static readonly object Unreadable = new();

    /// <summary>
    /// The value of <paramref name="text"/> under <paramref name="parser"/>: null for an empty text,
    /// <see cref="Unreadable"/> for one the parser does not read.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static object? Parse(Func<string, object?> parser, string text)
        => text.Length == 0 ? null : parser(text);

    /// <summary>
    /// The parser of a column of <paramref name="clrType"/>, or null for a text column. It returns
    /// <see cref="Unreadable"/> for a text it does not read, a decimal past <paramref name="width"/> included.
    /// </summary>
    internal static Func<string, object?>? ParserOf(Type clrType, DecimalWidth? width = null)
    {
        if (clrType == typeof(Guid))
            return static s => Guid.TryParse(s, out var g) ? g : Unreadable;

        if (clrType == typeof(int))
            return static s => TextNumber.TryReadInteger(s, out int v) ? v : Unreadable;

        if (clrType == typeof(long))
            return static s => TextNumber.TryReadInteger(s, out long v) ? v : Unreadable;

        if (clrType == typeof(double))
            return static s => TextNumber.TryReadDouble(s, out var v) ? v : Unreadable;

        if (clrType == typeof(float))
            return static s => TextNumber.TryReadFloat(s, out var v) ? v : Unreadable;

        if (clrType == typeof(decimal))
        {
            var column = width ?? DecimalWidth.Undeclared;
            return s => TextNumber.TryReadDecimal(s, out var v) && column.TryRead(v, out var read) ? read : Unreadable;
        }

        if (clrType == typeof(bool))
            return static s =>
            {
                if (bool.TryParse(s, out var b)) return b;
                return s.ToLowerInvariant() switch { "1" or "yes" or "true" => true, "0" or "no" or "false" => false, _ => Unreadable };
            };

        if (clrType == typeof(DateTime))
            return ReadDateTime;

        if (clrType == typeof(DateTimeOffset))
            return ReadDateTimeOffset;

        if (clrType == typeof(DateOnly))
            return ReadDate;

        if (clrType == typeof(TimeOnly))
            return ReadTime;

        // A string column, or a type no parser reads: the cell stays text.
        return null;
    }

    /// <summary>The value of a <c>datetime</c> cell, under <see cref="TemporalNormalization.TryParseWallClock"/>.</summary>
    internal static object ReadDateTime(string text)
        => TemporalNormalization.TryParseWallClock(text, out var value) && KeepsMoment(value.Ticks) ? value : Unreadable;

    /// <summary>
    /// The value of a <c>datetimeoffset</c> cell, under <see cref="TemporalNormalization.TryParseInstant"/>, in
    /// UTC: Arrow keeps no offset per value, so one kept here would be gone behind the next columnar step.
    /// </summary>
    internal static object ReadDateTimeOffset(string text)
        => TemporalNormalization.TryParseInstant(text, out var value) && KeepsMoment(value.Ticks) ? value.ToUniversalTime() : Unreadable;

    /// <summary>The value of a <c>date32</c> or <c>date64</c> cell: an ISO date, nothing a culture spells.</summary>
    internal static object ReadDate(string text)
        => DateOnly.TryParseExact(text, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var value)
            ? value
            : Unreadable;

    /// <summary>The value of a <c>time32</c> or <c>time64</c> cell, under <see cref="TemporalNormalization.TryParseTimeOfDay"/>.</summary>
    internal static object ReadTime(string text)
        => TemporalNormalization.TryParseTimeOfDay(text, out var value) && KeepsMoment(value.Ticks) ? value : Unreadable;

    /// <summary>Whether a moment or a time of day has no digit below the microsecond its column counts in, which would drop it.</summary>
    internal static bool KeepsMoment(long ticks) => TemporalUnits.IsWhole(ticks, TimeUnit.Microsecond);

    /// <summary>
    /// Whether inference may call a text a date. <see cref="DateTime.TryParse(string, IFormatProvider, DateTimeStyles, out DateTime)"/>
    /// alone also reads <c>1,5</c> as the fifth of January of the current year: a date needs a
    /// separator or a month's name. A text finer than the microsecond stays a text, which keeps its digits.
    /// </summary>
    internal static bool ReadsAsDate(string text)
        => text.Any(c => char.IsLetter(c) || c is '-' or '/' or ':')
           && TemporalNormalization.TryParseWallClock(text, out var value) && KeepsMoment(value.Ticks);

    /// <summary>
    /// Stops the run on a cell the column's type does not read. <paramref name="sampledRows"/> is the
    /// sample the type was inferred from, or null when the type was declared. The value is not
    /// quoted: a refused cell can hold anything the source holds.
    /// </summary>
    [DoesNotReturn]
    [MethodImpl(MethodImplOptions.NoInlining)]
    internal static void Refuse(string where, string column, Type type, int? sampledRows)
    {
        var hint = TypeHelper.HintFor(type) ?? type.Name;
        var problem = $"holds a text that does not read as {hint}" + (
            type == typeof(decimal) ? ": not a number, or more digits than its width holds"
            : type == typeof(DateTime) || type == typeof(DateTimeOffset) || type == typeof(TimeOnly)
                ? ": another spelling, or digits below the microsecond"
            : "");
        throw sampledRows is { } sample
            ? new ColumnValueRefusedException(
                where, column, $"inferred as {hint} from the first {sample} row(s) by '--auto-column-types'", problem,
                "Declare the column's type with '--column-types' ('string' keeps the text), or raise " +
                "'--max-sample' if the sample did not reach this cell.")
            : new ColumnValueRefusedException(
                where, column, $"declared {hint}", problem, "Correct the cell, or declare the column 'string'.");
    }

    /// <summary>
    /// The refusal of a value a text reader read and its column's Arrow type cannot take, when the batch
    /// is serialized. <paramref name="firstRecord"/> is the one-based position of the batch's first record.
    /// </summary>
    internal static ColumnValueRefusedException Unfit(ArrowValueException fault, Schema schema, string source, long firstRecord)
        => ColumnValueRefusedException.Unfit(
            fault, schema, $"{source} record {firstRecord + (fault.Record ?? 1) - 1}",
            "Correct the value, or declare the column 'string', which keeps its text.");

    /// <summary>The refusal of a record that gives no value for <paramref name="field"/>, which the declared schema says is never null.</summary>
    internal static ColumnValueRefusedException Missing(string where, Field field)
        => new(where, field.Name, $"declared {ArrowTypeMap.Spell(field.DataType)}, never null", "has no value",
            "Correct the record, or declare the column nullable in the schema.");

    /// <summary>
    /// Stops the run on a batch that holds a null in a column its schema declares never null, which no Arrow builder refuses:
    /// a writer and a saved contract would both take the promise as kept.
    /// </summary>
    internal static void RefuseNulls(RecordBatch batch, string source, long firstRecord)
    {
        for (var i = 0; i < batch.ColumnCount; i++)
        {
            var field = batch.Schema.GetFieldByIndex(i);
            var cells = batch.Column(i);
            if (field.IsNullable || cells.NullCount == 0) continue;

            var row = Enumerable.Range(0, cells.Length).First(cells.IsNull);
            batch.Dispose();
            throw Missing($"{source} record {firstRecord + row}", field);
        }
    }
}
