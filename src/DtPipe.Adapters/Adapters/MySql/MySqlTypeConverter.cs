using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.MySql;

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

    public string NativeTypeOf(Field field) => MySqlColumns.Decimal.Spell(field) ?? MySqlColumns.KeywordOf(new PipeColumnInfo(field).ClrType);

    public Field FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, MySqlColumns.ClrOf(nativeType), precision, scale, nullable);
}
