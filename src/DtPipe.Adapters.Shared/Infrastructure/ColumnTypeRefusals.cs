using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.Shared.Infrastructure;

/// <summary>Building blocks of <see cref="IColumnTypeGate.RefuseColumns"/> that several writers share.</summary>
public static class ColumnTypeRefusals
{
    /// <summary>
    /// One refusal per field the writer cannot carry. A gate accepts what
    /// <see cref="ArrowTypeMap.HasValueReading"/> lists, so an Arrow type nobody named is refused rather
    /// than failing at its first value; <paramref name="acceptedInstead"/> answers for the rest, and its
    /// null answer means the writer carries the field as it is. Only a writer that hands a batch on
    /// without reading a value has no gate. A struct with two fields of one name, case ignored, is
    /// refused with that cause and no type instead (<see cref="ArrowTypeMap.SameNameFields"/>): its rows
    /// read as a dictionary keyed by any casing, and a cast to text keeps the collision.
    /// </summary>
    public static IReadOnlyList<ColumnTypeRefusal> Collect(Schema schema, Func<Field, IReadOnlyList<IArrowType>?> acceptedInstead)
    {
        List<ColumnTypeRefusal>? refusals = null;
        foreach (var field in schema.FieldsList)
        {
            if (ArrowTypeMap.SameNameFields(field.DataType) is { } sameName)
            {
                (refusals ??= []).Add(new ColumnTypeRefusal(field, [], $"{sameName}: rename one of them at the source"));
                continue;
            }
            var accepted = ArrowTypeMap.HasValueReading(field.DataType) ? acceptedInstead(field) : FormWithAReading(field.DataType);
            if (accepted is not null)
                (refusals ??= []).Add(new ColumnTypeRefusal(field, accepted));
        }
        return refusals ?? (IReadOnlyList<ColumnTypeRefusal>)[];
    }

    /// <summary>The type a person casts a column with no reading to: the same values where one holds them, else their text.</summary>
    private static IReadOnlyList<IArrowType> FormWithAReading(IArrowType type) => type switch
    {
        LargeBinaryType or BinaryViewType => [BinaryType.Default],
        HalfFloatType => [FloatType.Default],
        _ => [StringType.Default]
    };

    /// <summary>
    /// What a 128-bit integer (DuckDB's HUGEINT, the <c>arrow.opaque</c> field of an <see cref="Int128"/>)
    /// is accepted as by a writer with no type that holds every value: its text, the one form that keeps
    /// all 39 digits; null for any other field. The writer never spells the number itself.
    /// </summary>
    public static IReadOnlyList<IArrowType>? WideInteger(Field field)
        => ArrowTypeMapper.GetClrTypeFromField(field) is var t && (t == typeof(Int128) || t == typeof(UInt128))
            ? [StringType.Default]
            : null;

    /// <summary>
    /// What an integer column is accepted as by a writer whose type table <paramref name="holds"/> no row for its storage's
    /// CLR type: the narrowest signed type that holds every value (<see cref="SignedHolding"/>); null for any other field.
    /// The column is refused, never widened. A canonical bool8 (<see cref="ArrowTypeMap.IsBool8"/>) stands for a boolean and is never
    /// refused here; a bool8 tag over other storage is judged as that storage.
    /// </summary>
    public static IReadOnlyList<IArrowType>? UnheldInteger(Field field, Func<Type, bool> holds)
        => field.DataType is IntegerType type
           && !ArrowTypeMap.IsBool8(field)
           && !holds(ArrowTypeMapper.GetClrType(type))
            ? SignedHolding(type)
            : null;

    /// <summary>
    /// The narrowest signed type that holds every value of an integer width a format lacks, for the
    /// person who chooses to cast to it. The writer never casts: it names the type.
    /// </summary>
    public static IReadOnlyList<IArrowType> SignedHolding(IArrowType integer) => integer switch
    {
        Int8Type or UInt8Type => [Int16Type.Default],
        UInt16Type => [Int32Type.Default],
        UInt32Type => [Int64Type.Default],
        UInt64Type => [new Decimal128Type(20, 0)],
        _ => []
    };
}
