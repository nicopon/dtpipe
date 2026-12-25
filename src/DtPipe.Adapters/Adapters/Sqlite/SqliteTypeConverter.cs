using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Sqlite;

/// <summary>
/// SQLite-specific type mapper implementing CLR ↔ SQLite type conversions.
/// </summary>
public class SqliteTypeConverter : ITypeMapper
{
    public static readonly SqliteTypeConverter Instance = new();

    public string MapToProviderType(Type clrType) => SqliteColumns.KeywordOf(clrType);

    public Type MapFromProviderType(string providerType) => SqliteColumns.ClrOf(providerType);

    public Field? FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, SqliteColumns.ClrOf(nativeType), precision, scale, nullable);

    public string BuildNativeType(string dataType, int? dataLength, int? precision, int? scale, int? charLength)
    {
        // Fallback as acceptable per Tâche 2.2 step 3
        return dataType;
    }
}
