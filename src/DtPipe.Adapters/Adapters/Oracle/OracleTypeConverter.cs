using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Oracle;

/// <summary>
/// Oracle-specific type mapper implementing CLR ↔ Oracle type conversions.
/// </summary>
public class OracleTypeConverter : ITypeMapper
{
    public static readonly OracleTypeConverter Instance = new();

    public DecimalSpelling DecimalType => OracleColumns.Number;

    public string MapToProviderType(Type clrType) => OracleColumns.KeywordOf(clrType);

    public Type MapFromProviderType(string providerType) => OracleColumns.ClrOf(providerType);

    public Field? FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable)
        => TargetField.Of(name, OracleColumns.ClrOf(nativeType), precision, scale, nullable);

    public string BuildNativeType(string dataType, int? dataLength, int? precision, int? scale, int? charLength)
        => OracleColumns.NativeTypeOf(dataType, dataLength, precision, scale, charLength);

    // === Oracle-specific methods (not part of ITypeMapper) ===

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
