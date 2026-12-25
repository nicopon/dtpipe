using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Models;
using System.Linq;

namespace DtPipe.Core.Infrastructure.Arrow;

public static class ArrowSchemaFactory
{
    /// <summary>The schema of the columns: each one's field, as the batches of the stream carry it.</summary>
    public static Schema Create(IReadOnlyList<PipeColumnInfo> columns)
    {
        var fields = new Field[columns.Count];
        for (var i = 0; i < fields.Length; i++) fields[i] = columns[i].Field;
        return new Schema(fields, null);
    }

    /// <summary>The columns of <paramref name="schema"/>, each described by its field.</summary>
    public static IReadOnlyList<PipeColumnInfo> ToPipeColumns(Schema schema)
        => schema.FieldsList.Select(f => new PipeColumnInfo(f)).ToList();

    /// <summary>
    /// The width an Arrow decimal declares, a list's being its element's: what <see cref="PipeColumnInfo.Precision"/>
    /// and <see cref="PipeColumnInfo.Scale"/> report. A decimal marked undeclared reports none: the default it carries is
    /// not something the source said.
    /// </summary>
    public static (int? Precision, int? Scale) DeclaredWidth(Field f)
    {
        if (ArrowTypeMap.IsUndeclaredDecimal(f)) return (null, null);

        return f.DataType switch
        {
            Decimal128Type d => (d.Precision, d.Scale),
            ListType l => DeclaredWidth(l.ValueField),
            FixedSizeListType l => DeclaredWidth(l.ValueField),
            _ => (null, null)
        };
    }
}
