using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Oracle;

public class OracleTypeConverter : ITypeMapper
{
    public static readonly OracleTypeConverter Instance = new();

    public string NativeTypeOf(Field field) => OracleColumns.Number.Spell(field) ?? OracleColumns.KeywordOf(new PipeColumnInfo(field).ClrType);

    public Field FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, OracleColumns.ClrOf(nativeType), precision, scale, nullable);

    /// <summary>
    /// The value ODP.NET binds for <paramref name="value"/> so the column holds what it says: a UUID as
    /// its RFC 4122 bytes, an instant with its offset (a bare DateTimeOffset is read in the session's
    /// zone), a date as the midnight an Oracle DATE stores, an unsigned integer as the number it is.
    /// </summary>
    public static object ToBindValue(object value) => value switch
    {
        Guid g => Apache.Arrow.Serialization.Mapping.Rfc4122Guid.ToBigEndianBytes(g),
        DateTimeOffset dto => new global::Oracle.ManagedDataAccess.Types.OracleTimeStampTZ(
            dto.DateTime, dto.Offset.ToString(dto.Offset < TimeSpan.Zero ? "\\-hh\\:mm" : "\\+hh\\:mm")),
        DateOnly d => d.ToDateTime(TimeOnly.MinValue),
        sbyte i8 => (int)i8,
        ushort u16 => (int)u16,
        uint u32 => (long)u32,
        ulong u64 => (decimal)u64,
        _ => value
    };
}
