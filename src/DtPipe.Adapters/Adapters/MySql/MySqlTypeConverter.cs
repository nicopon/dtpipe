using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.MySql;

/// <summary>
/// MySQL-specific type mapper implementing CLR ↔ MySQL type conversions.
/// </summary>
public class MySqlTypeConverter : ITypeMapper
{
    public static readonly MySqlTypeConverter Instance = new();

    /// <summary>
    /// Length used for a string column that participates in a key. LONGTEXT cannot be indexed
    /// without a prefix length, so key columns get a VARCHAR instead — 255 utf8mb4 characters is
    /// 1020 bytes, comfortably inside InnoDB's 3072-byte index limit. Same trade-off SQL Server
    /// makes with NVARCHAR(450); see <see cref="MySqlDataWriter.GetCreateTableSql"/>.
    /// </summary>
    public const string KeyStringType = "VARCHAR(255)";

    public DecimalSpelling DecimalType => MySqlColumns.Decimal;

    public string MapToProviderType(Type clrType) => MySqlColumns.KeywordOf(clrType);

    public Type MapFromProviderType(string providerType) => MySqlColumns.ClrOf(providerType);

    public Field? FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, MySqlColumns.ClrOf(nativeType), precision, scale, nullable);

    public string BuildNativeType(string dataType, int? dataLength, int? precision, int? scale, int? charLength)
    {
        // Introspection already hands back COLUMN_TYPE, which is the fully-rendered native type
        // ("varchar(255)", "decimal(38,9)", "int unsigned"). Re-deriving it from the parts would
        // only lose the unsigned/zerofill attributes that COLUMN_TYPE carries and DATA_TYPE drops.
        var typeLower = dataType.ToLowerInvariant();
        if (typeLower.Contains('(') || typeLower.Contains(' ')) return dataType;

        var length = charLength ?? dataLength;
        if (length is > 0 && (typeLower.Contains("char") || typeLower.Contains("binary")))
            return $"{dataType}({length.Value})";

        if (precision.HasValue && scale.HasValue && (typeLower == "decimal" || typeLower == "numeric"))
            return $"{dataType}({precision.Value},{scale.Value})";

        return dataType;
    }
}
