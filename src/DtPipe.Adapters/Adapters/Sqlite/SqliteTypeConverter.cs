using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Sqlite;

public class SqliteTypeConverter : ITypeMapper
{
    public static readonly SqliteTypeConverter Instance = new();

    public string NativeTypeOf(Field field) => SqliteColumns.KeywordOf(new PipeColumnInfo(field).ClrType);

    public Field FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, SqliteColumns.ClrOf(nativeType), precision, scale, nullable);
}
