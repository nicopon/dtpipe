using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Core.Infrastructure.Readers;

/// <summary>
/// A field's type as text that differs exactly when a value read through it would: type id,
/// temporal unit and zone, decimal precision and scale, fixed width, nested value types and the
/// extension name. Nullability is left out, so a required column and an optional one are the same type.
/// </summary>
public static class ArrowTypeSignature
{
    private const string ExtensionNameKey = "ARROW:extension:name";

    public static string Of(Field field)
    {
        var signature = Of(field.DataType);
        return field.HasMetadata && field.Metadata.TryGetValue(ExtensionNameKey, out var extension)
            ? $"{signature} (extension {extension})"
            : signature;
    }

    /// <summary>The same of a type alone, with no extension to name.</summary>
    public static string Of(IArrowType type) => type switch
    {
        TimestampType t => $"timestamp[{t.Unit}, {(string.IsNullOrEmpty(t.Timezone) ? "no zone" : t.Timezone)}]",
        Time32Type t => $"time32[{t.Unit}]",
        Time64Type t => $"time64[{t.Unit}]",
        DurationType t => $"duration[{t.Unit}]",
        Decimal128Type t => $"decimal128({t.Precision}, {t.Scale})",
        Decimal256Type t => $"decimal256({t.Precision}, {t.Scale})",
        FixedSizeBinaryType t => $"fixed_size_binary[{t.ByteWidth}]",
        FixedSizeListType t => $"fixed_size_list[{t.ListSize}]<{Of(t.ValueDataType)}>",
        ListType t => $"{t.Name}<{Of(t.ValueDataType)}>",
        LargeListType t => $"{t.Name}<{Of(t.ValueDataType)}>",
        StructType t => $"struct<{string.Join(", ", t.Fields.Select(f => $"{f.Name}: {Of(f)}"))}>",
        _ => type.Name,
    };
}
