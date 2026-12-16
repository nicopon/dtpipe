using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// DuckDB-specific type mapper implementing CLR ↔ DuckDB type conversions.
/// </summary>
public class DuckDbTypeConverter : ITypeMapper
{
    public static readonly DuckDbTypeConverter Instance = new();

    public DecimalSpelling DecimalType => DuckDbColumns.Decimal;

    public string MapToProviderType(Type clrType) => DuckDbColumns.KeywordOf(clrType);

    /// <summary>The column's type; a list of decimals carries the width its element declares.</summary>
    public string MapToProviderType(PipeColumnInfo column)
    {
        var underlying = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;
        if (underlying == typeof(decimal))
            return DecimalType.Spell(column.Precision, column.Scale) ?? MapToProviderType(column.ClrType);

        return DuckDbColumns.ListElementOf(underlying) is { } element
               && (Nullable.GetUnderlyingType(element) ?? element) == typeof(decimal)
               && DecimalType.Spell(column.Precision, column.Scale) is { } spelled
            ? spelled + "[]"
            : MapToProviderType(column.ClrType);
    }

    public Type MapFromProviderType(string providerType) => DuckDbColumns.ClrOf(providerType);

    public string BuildNativeType(string dataType, int? dataLength, int? precision, int? scale, int? charLength)
    {
        // Fallback as acceptable per Tâche 2.2 step 3
        return dataType;
    }
}
