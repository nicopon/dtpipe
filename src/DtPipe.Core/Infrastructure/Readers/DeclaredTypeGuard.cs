using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Core.Infrastructure.Readers;

/// <summary>
/// Refuses a batch whose schema is not its arrays: a column whose field reads its buffers otherwise than the array was
/// built, naming the column and what handed it over. A consumer reads a batch by its schema, and a field that does not
/// describe its array reads other values without a word.
/// </summary>
public static class DeclaredTypeGuard
{
    public static void Check(RecordBatch batch, string producer)
    {
        var fields = batch.Schema.FieldsList;
        for (var i = 0; i < fields.Count; i++)
            Check(fields[i], batch.Column(i), producer);
    }

    public static void Check(Field declared, IArrowArray column, string producer)
    {
        var built = column.Data.DataType;
        if (ReferenceEquals(declared.DataType, built) || Describes(declared.DataType, built)) return;
        throw new InvalidOperationException(
            $"Column '{declared.Name}' is declared {ArrowTypeSignature.Of(declared.DataType)} and {producer} hands it over as "
            + $"{ArrowTypeSignature.Of(built)}: read under the declared type, its cells would be other values.");
    }

    /// <summary>
    /// Whether <paramref name="declared"/> describes an array built as <paramref name="built"/>: the same layout,
    /// unit, decimal scale and width, and a zone on both or on neither. A zone's name and a decimal's precision change no
    /// buffer, nor does the name of a list's or a map's child.
    /// </summary>
    public static bool Describes(IArrowType declared, IArrowType built) => (declared, built) switch
    {
        // Before FixedSizeBinaryType, which every decimal type derives from.
        (Decimal32Type x, Decimal32Type y) => x.Scale == y.Scale,
        (Decimal64Type x, Decimal64Type y) => x.Scale == y.Scale,
        (Decimal128Type x, Decimal128Type y) => x.Scale == y.Scale,
        (Decimal256Type x, Decimal256Type y) => x.Scale == y.Scale,
        (FixedSizeBinaryType x, FixedSizeBinaryType y) => x.TypeId == y.TypeId && x.ByteWidth == y.ByteWidth,
        (TimestampType x, TimestampType y) => x.Unit == y.Unit && string.IsNullOrEmpty(x.Timezone) == string.IsNullOrEmpty(y.Timezone),
        (Time32Type x, Time32Type y) => x.Unit == y.Unit,
        (Time64Type x, Time64Type y) => x.Unit == y.Unit,
        (DurationType x, DurationType y) => x.Unit == y.Unit,
        (IntervalType x, IntervalType y) => x.Unit == y.Unit,
        (DictionaryType x, DictionaryType y) => Describes(x.IndexType, y.IndexType) && Describes(x.ValueType, y.ValueType),
        (MapType x, MapType y) => Describes(x.KeyField.DataType, y.KeyField.DataType) && Describes(x.ValueField.DataType, y.ValueField.DataType),
        (StructType x, StructType y) => x.Fields.Count == y.Fields.Count
            && x.Fields.Zip(y.Fields).All(p => p.First.Name == p.Second.Name && Describes(p.First.DataType, p.Second.DataType)),
        (UnionType x, UnionType y) => x.Mode == y.Mode && x.TypeIds.SequenceEqual(y.TypeIds) && SameChildren(x, y),
        (FixedSizeListType x, FixedSizeListType y) => x.ListSize == y.ListSize && SameChildren(x, y),
        (NestedType x, NestedType y) => x.TypeId == y.TypeId && SameChildren(x, y),
        _ => declared.TypeId == built.TypeId,
    };

    private static bool SameChildren(NestedType x, NestedType y)
        => x.Fields.Count == y.Fields.Count && x.Fields.Zip(y.Fields).All(p => Describes(p.First.DataType, p.Second.DataType));
}
