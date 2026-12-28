using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Validation;

namespace DtPipe.Contracts;

/// <summary>What one column's change is, between two versions of a contract.</summary>
public enum ContractChangeKind
{
    Added,
    Removed,
    TypeChanged,
    TypeWidened,
    PrecisionReduced,
    TimezoneChanged,
    ExtensionRemoved,
    NullabilityRelaxed,
    NullabilityTightened,
}

/// <param name="Column">
/// The column the change is about, or the path to the field inside it: <c>address.city</c> for a field of a
/// struct, <c>tags[]</c> for the element of a list, <c>attributes[key]</c> and <c>attributes[value]</c> for
/// the two sides of a map, joined when they nest (<c>orders[].amount</c>).
/// </param>
/// <param name="Kind">What changed.</param>
/// <param name="Breaking">Whether a consumer the old contract satisfied is no longer satisfied.</param>
/// <param name="Detail">One line, naming both sides.</param>
public sealed record ContractChange(string Column, ContractChangeKind Kind, bool Breaking, string Detail);

/// <summary>
/// Compares two contracts in one direction: <b>does the new one still satisfy a consumer the old
/// one satisfied?</b>
///
/// <para>
/// The direction is the whole point and it is not symmetric. A column the producer adds is
/// harmless — a consumer ignores what it does not read. A column the producer drops is not, and
/// no amount of care on the consumer's side recovers it.
/// </para>
/// </summary>
/// <remarks>
/// The rules live here once, over Arrow types, because that is what a contract carries. Precision,
/// scale, timestamp zone and extension metadata have no CLR equivalent to compare — mapping to CLR
/// first would silently answer "decimal vs decimal: fine" for a change from
/// <c>decimal128:38:18</c> to <c>decimal128:9:2</c>.
///
/// <para>
/// Numeric widening is the exception, and it is <b>delegated</b> to <see cref="ArrowWidening"/>
/// (<c>Apache.Arrow.Serialization</c>, beside the appender it is drawn from), the one rule the
/// target-table analysis reads too, rather than restated. Two widening tables would eventually
/// disagree about whether a producer's change is breaking, and only one of them gates a pull request.
/// </para>
///
/// <para>
/// A nested type is compared field by field, by the rules of a column: an element that widens is
/// compatible, a struct field that disappears breaks. Equality of the whole type would refuse both.
/// </para>
///
/// <para>
/// A column whose type no row gave (<see cref="PipeColumnInfo.UnseenTypeKey"/>), on either side, is judged by its name and
/// its nullability alone: the type its source publishes in the meantime is not one it announces.
/// </para>
/// </remarks>
public static class ContractDiff
{
    private const string ExtensionKey = "ARROW:extension:name";

    /// <summary>Every change from <paramref name="older"/> to <paramref name="newer"/>.</summary>
    public static IReadOnlyList<ContractChange> Compare(DataContract older, DataContract newer)
        => Compare(older.ToArrowSchema(), newer.ToArrowSchema());

    /// <summary>Every change from <paramref name="older"/> to <paramref name="newer"/>.</summary>
    public static IReadOnlyList<ContractChange> Compare(Schema older, Schema newer)
    {
        return [.. CompareFields("", older.FieldsList, newer.FieldsList)];
    }

    /// <summary>
    /// The changes between two lists of named fields, a schema's columns or a struct's fields, each reported under
    /// <paramref name="prefix"/>.
    /// </summary>
    private static IEnumerable<ContractChange> CompareFields(string prefix, IReadOnlyList<Field> older, IReadOnlyList<Field> newer)
    {
        // By name, never by position: a writer resolves columns by name, so a reordering is not a
        // change. Comparing positionally would report every column of a reordered schema.
        foreach (var was in older.OrderBy(f => f.Name, StringComparer.Ordinal))
        {
            if (Named(newer, was.Name) is { } now)
                foreach (var change in CompareField(prefix + now.Name, was, now))
                    yield return change;
            else
                yield return new ContractChange(prefix + was.Name, ContractChangeKind.Removed, true,
                    "dropped by the producer");
        }

        foreach (var now in newer.OrderBy(f => f.Name, StringComparer.Ordinal))
            if (Named(older, now.Name) is null)
                yield return new ContractChange(prefix + now.Name, ContractChangeKind.Added, false,
                    $"new, {Describe(now.DataType)} — a consumer ignores what it does not read");
    }

    /// <summary>The field of that name, whatever its case, the exact spelling first: a JSON object may hold both <c>id</c> and <c>ID</c>.</summary>
    private static Field? Named(IReadOnlyList<Field> fields, string name)
        => fields.FirstOrDefault(f => f.Name == name)
            ?? fields.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase));

    /// <summary>True when nothing in <paramref name="changes"/> breaks a consumer.</summary>
    public static bool IsCompatible(IEnumerable<ContractChange> changes) => !changes.Any(c => c.Breaking);

    private static IEnumerable<ContractChange> CompareField(string column, Field before, Field after)
    {
        // A producer that starts sending NULL where it never did breaks a consumer that relied on
        // it. The reverse only narrows what the producer emits, which no consumer can notice.
        if (!before.IsNullable && after.IsNullable)
            yield return new ContractChange(column, ContractChangeKind.NullabilityRelaxed, true,
                "was never null, may now be null");
        else if (before.IsNullable && !after.IsNullable)
            yield return new ContractChange(column, ContractChangeKind.NullabilityTightened, false,
                "may no longer be null");

        if (PipeColumnInfo.IsTypeUnseen(before) || PipeColumnInfo.IsTypeUnseen(after)) yield break;

        if (Extension(before) is { } wasExtension && Extension(after) != wasExtension)
            yield return new ContractChange(column, ContractChangeKind.ExtensionRemoved, true,
                Extension(after) is { } nowExtension
                    ? $"extension type changed, {wasExtension} → {nowExtension}"
                    : $"extension type {wasExtension} dropped — the value arrives as raw storage");

        foreach (var change in CompareType(column, before.DataType, after.DataType))
            yield return change;
    }

    private static IEnumerable<ContractChange> CompareType(string column, IArrowType before, IArrowType after)
    {
        // A dictionary is storage: a reader hands over its values, so a contract captured on one still
        // describes the column, and a column that comes to arrive in one keeps its contract.
        if (before is DictionaryType wasDictionary) before = wasDictionary.ValueType;
        if (after is DictionaryType nowDictionary) after = nowDictionary.ValueType;

        if (Describe(before) == Describe(after))
        {
            foreach (var change in CompareChildren(column, before, after))
                yield return change;
            yield break;
        }

        // Decimals carry precision and scale, and losing either loses data. Checked before the
        // numeric lattice, which sees both sides as 'decimal' and would call this compatible.
        if (before is Decimal128Type or Decimal256Type && after is Decimal128Type or Decimal256Type)
        {
            var (wasPrecision, wasScale) = ArrowTypeMap.DecimalShape(before)!.Value;
            var (nowPrecision, nowScale) = ArrowTypeMap.DecimalShape(after)!.Value;
            if (nowPrecision < wasPrecision || nowScale < wasScale)
                yield return new ContractChange(column, ContractChangeKind.PrecisionReduced, true,
                    $"{Describe(before)} → {Describe(after)}, narrower");
            else
                yield return new ContractChange(column, ContractChangeKind.TypeWidened, false,
                    $"{Describe(before)} → {Describe(after)}, wider");
            yield break;
        }

        // A timestamp's zone is part of what the value MEANS, not of how wide it is: dropping it
        // turns an instant into a wall clock, and nothing downstream can tell which it received.
        if (before is TimestampType wasTimestamp && after is TimestampType nowTimestamp
            && !string.Equals(wasTimestamp.Timezone, nowTimestamp.Timezone, StringComparison.Ordinal))
        {
            yield return new ContractChange(column, ContractChangeKind.TimezoneChanged, true,
                string.IsNullOrEmpty(nowTimestamp.Timezone)
                    ? $"time zone {wasTimestamp.Timezone} dropped — an instant becomes a wall clock"
                    : $"time zone {wasTimestamp.Timezone ?? "none"} → {nowTimestamp.Timezone}");
            yield break;
        }

        if (ArrowWidening.Widens(before, after))
        {
            yield return new ContractChange(column, ContractChangeKind.TypeWidened, false,
                $"{Describe(before)} → {Describe(after)}, wider");
            yield break;
        }

        yield return new ContractChange(column, ContractChangeKind.TypeChanged, true,
            $"{Describe(before)} → {Describe(after)}");
    }

    /// <summary>
    /// The changes inside two nested types of one spelling. A struct's fields are found by name; a list's element,
    /// a map's key and value and a union's members have a place and not a name, since what a producer calls an
    /// element (<c>item</c>, <c>element</c>) says nothing of the value.
    /// </summary>
    private static IEnumerable<ContractChange> CompareChildren(string column, IArrowType before, IArrowType after)
        => (before, after) switch
        {
            (StructType was, StructType now) => CompareFields(column + ".", was.Fields, now.Fields),
            (MapType was, MapType now) =>
                CompareField(column + "[key]", was.KeyField, now.KeyField)
                    .Concat(CompareField(column + "[value]", was.ValueField, now.ValueField)),
            // The spelling of a union holds its type ids, so both sides have the same members in the same places.
            (UnionType was, UnionType now) =>
                was.Fields.Zip(now.Fields).Zip(was.TypeIds)
                    .SelectMany(m => CompareField($"{column}[{m.Second}]", m.First.First, m.First.Second)),
            // The runs are storage, as a dictionary's keys are: the values are the column.
            (RunEndEncodedType was, RunEndEncodedType now) => CompareField(column, was.ValuesField, now.ValuesField),
            (NestedType { Fields: [var was] }, NestedType { Fields: [var now] }) => CompareField(column + "[]", was, now),
            _ => []
        };

    private static string? Extension(Field field)
        => field.Metadata is not null && field.Metadata.TryGetValue(ExtensionKey, out var name) ? name : null;

    /// <summary>
    /// The type as the contract spells it, so a message names what the file says rather than a
    /// .NET class the reader never saw. A nested type is spelled without its fields, which
    /// <see cref="CompareChildren"/> compares.
    /// </summary>
    private static string Describe(IArrowType type)
    {
        var field = new Field("x", type, true);
        var json = ArrowSchemaSerializer.SerializeCompact(new Schema([field], null));
        var marker = "\"type\":\"";
        var start = json.IndexOf(marker, StringComparison.Ordinal) + marker.Length;
        var end = json.IndexOf('"', start);
        return json[start..end];
    }
}
