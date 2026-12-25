using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.PostgreSQL;

public class PostgreSqlTypeConverter : ITypeMapper
{
    public static readonly PostgreSqlTypeConverter Instance = new();

    public DecimalSpelling DecimalType => PostgreSqlColumns.Numeric;

    public string MapToProviderType(Type clrType) => PostgreSqlColumns.KeywordOf(clrType);

    public Type MapFromProviderType(string providerType) => PostgreSqlColumns.ClrOf(providerType);

    public Field? FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, PostgreSqlColumns.ClrOf(nativeType), precision, scale, nullable);

    public string BuildNativeType(string dataType, int? dataLength, int? precision, int? scale, int? charLength)
    {
        // The type as the target reports it: a column's native type is never rebuilt from its parts here.
        return dataType;
    }
}
