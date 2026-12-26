using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.PostgreSQL;

public class PostgreSqlTypeConverter : ITypeMapper
{
    public static readonly PostgreSqlTypeConverter Instance = new();

    public string NativeTypeOf(Field field) => PostgreSqlColumns.Numeric.Spell(field) ?? PostgreSqlColumns.KeywordOf(new PipeColumnInfo(field).ClrType);

    public Field FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, PostgreSqlColumns.ClrOf(nativeType), precision, scale, nullable);
}
