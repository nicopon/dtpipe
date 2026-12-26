using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.SqlServer;

public class SqlServerTypeConverter : ITypeMapper
{
    public static readonly SqlServerTypeConverter Instance = new();

    public string NativeTypeOf(Field field) => SqlServerColumns.Decimal.Spell(field) ?? SqlServerColumns.KeywordOf(new PipeColumnInfo(field).ClrType);

    public Field FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, SqlServerColumns.ClrOf(nativeType), precision, scale, nullable);
}
