using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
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
    /// buffer, nor does an extension or the name of a list's or a map's child.
    /// </summary>
    public static bool Describes(IArrowType declared, IArrowType built)
        => ArrowTypeEquality.Same(declared, built, ArrowTypeFacets.DecimalPrecision | ArrowTypeFacets.ZoneName | ArrowTypeFacets.Extension);
}
