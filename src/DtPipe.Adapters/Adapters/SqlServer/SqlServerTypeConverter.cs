using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.SqlServer;

/// <summary>
/// SQL Server-specific type mapper implementing CLR ↔ SQL Server type conversions.
/// </summary>
public class SqlServerTypeConverter : ITypeMapper
{
    public static readonly SqlServerTypeConverter Instance = new();

    public DecimalSpelling DecimalType => SqlServerColumns.Decimal;

    public string MapToProviderType(Type clrType) => SqlServerColumns.KeywordOf(clrType);

    public Type MapFromProviderType(string providerType) => SqlServerColumns.ClrOf(providerType);

    public Field? FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, SqlServerColumns.ClrOf(nativeType), precision, scale, nullable);

    public string BuildNativeType(string dataType, int? dataLength, int? precision, int? scale, int? charLength)
    {
        var typeLower = dataType.ToLowerInvariant();
        var fullType = dataType;
        var length = charLength ?? dataLength;

        // Handle char/varchar/binary/varbinary
        if (length.HasValue && (typeLower.Contains("char") || typeLower.Contains("binary")))
        {
            var lenStr = length.Value == -1 ? "MAX" : length.Value.ToString();
            return $"{fullType}({lenStr})";
        }

        // Handle decimal/numeric
        if (precision.HasValue && scale.HasValue && (typeLower == "decimal" || typeLower == "numeric"))
        {
            return $"{fullType}({precision.Value},{scale.Value})";
        }

        // Handle datetime types with precision
        if (precision.HasValue && (typeLower.Contains("datetime2") || typeLower.Contains("datetimeoffset") || typeLower.Contains("time")))
        {
            return $"{fullType}({precision.Value})";
        }

        return fullType;
    }
}
