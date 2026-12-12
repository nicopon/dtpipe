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

    /// <summary>
    /// Builds the Arrow schema from <paramref name="columns"/> (PipeColumnInfo — the authoritative
    /// source for column types after the InitializeAsync chain), then enriches individual fields from
    /// <paramref name="richSchema"/> when the base Arrow type is compatible, e.g. to preserve
    /// Timestamp timezone, Decimal precision/scale, or arrow.uuid metadata. If a field's base
    /// Arrow type in <paramref name="richSchema"/> differs from the PipeColumnInfo-derived type
    /// (schema mutation by a transformer), the PipeColumnInfo-derived field is kept. A column the CLR type
    /// cannot describe (a struct has no Arrow form of its own, a type with no reading reads as text) keeps
    /// the field it arrived in, so a writer's gate answers for the type the column really has.
    /// </summary>
    public static Schema CreateEnriched(IReadOnlyList<PipeColumnInfo> columns, Schema richSchema)
    {
        var fields = new List<Field>(columns.Count);
        foreach (var column in columns)
        {
            var richIdx = richSchema.GetFieldIndex(column.Name);
            var richField = richIdx >= 0 ? richSchema.GetFieldByIndex(richIdx) : null;

            if (richField != null
                && ArrowTypeMapper.GetClrTypeFromField(richField) == column.ClrType
                && (!ArrowTypeMapper.TryGetLogicalType(column.ClrType, out _) || !ArrowTypeMap.HasValueReading(richField.DataType)))
            {
                fields.Add(richField);
                continue;
            }

            var baseField = ArrowTypeMapper.GetField(column.Name, column.ClrType, column.IsNullable, column.Precision, column.Scale);
            // Accept the richer field only when the Arrow base type is the same C# class:
            // - TimestampType vs TimestampType (timezone enrichment): OK.
            // - StringType vs Int32Type (transformer mutation): NOT OK — keep PipeColumnInfo-derived field.
            fields.Add(richField != null && richField.DataType.GetType() == baseField.DataType.GetType()
                ? richField
                : baseField);
        }
        return new Schema(fields, null);
    }

    /// <summary>The columns of <paramref name="schema"/>, each described by its field.</summary>
    public static IReadOnlyList<PipeColumnInfo> ToPipeColumns(Schema schema)
        => schema.FieldsList.Select(f => new PipeColumnInfo(f)).ToList();

    /// <summary>
    /// The width an Arrow decimal declares, a list's being its element's: what <see cref="PipeColumnInfo.Precision"/>
    /// and <see cref="PipeColumnInfo.Scale"/> report. A decimal marked undeclared reports none: the default it carries is
    /// not something the source said; one whose mark carries a width past 38 digits reports that width, which a target
    /// created from the column declares. A Decimal256 past what a Decimal128 holds keeps its scale, which is what a reader
    /// of it prints: a CLR decimal never fills the digits lost.
    /// </summary>
    public static (int? Precision, int? Scale) DeclaredWidth(Field f)
    {
        if (ArrowTypeMap.TryReadDeclaredBeyond(f, out var declaredPrecision, out var declaredScale))
            return (declaredPrecision, declaredScale);
        if (ArrowTypeMap.IsUndeclaredDecimal(f)) return (null, null);

        var widest = ArrowTypeMap.DefaultDecimalType.Precision;
        return f.DataType switch
        {
            Decimal32Type d => (d.Precision, d.Scale),
            Decimal64Type d => (d.Precision, d.Scale),
            Decimal128Type d => (d.Precision, d.Scale),
            Decimal256Type d => d.Precision > widest && d.Scale < widest ? (widest, d.Scale) : (d.Precision, d.Scale),
            ListType l => DeclaredWidth(l.ValueField),
            FixedSizeListType l => DeclaredWidth(l.ValueField),
            _ => (null, null)
        };
    }
}
