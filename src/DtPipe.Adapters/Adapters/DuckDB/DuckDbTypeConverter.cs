using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// DuckDB-specific type mapper implementing CLR ↔ DuckDB type conversions.
/// </summary>
public class DuckDbTypeConverter : ITypeMapper
{
    public static readonly DuckDbTypeConverter Instance = new();

    /// <summary>The column's type; a list of decimals carries the width its element declares.</summary>
    public string NativeTypeOf(Field field)
    {
        var column = new PipeColumnInfo(field);
        return DuckDbColumns.Decimal.Spell(field)
               ?? (DuckDbColumns.ListElementOf(Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType) is { } element
                   && (Nullable.GetUnderlyingType(element) ?? element) == typeof(decimal)
                   && DuckDbColumns.Decimal.Spell(column.Precision, column.Scale) is { } spelled
                   ? spelled + "[]"
                   : DuckDbColumns.KeywordOf(column.ClrType));
    }

    public Field FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, DuckDbColumns.ClrOf(nativeType), precision, scale, nullable);
}
