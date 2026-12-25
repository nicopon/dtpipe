using System;
using System.Linq;
using Apache.Arrow.Types;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>What a comparison by <see cref="ArrowTypeEquality"/> leaves out: a difference its caller takes.</summary>
[Flags]
public enum ArrowTypeFacets
{
    None = 0,

    /// <summary>How many digits a decimal holds. Its scale and its storage width count whatever is left out.</summary>
    DecimalPrecision = 1,

    /// <summary>Which zone a timestamp names. That it has one, or none, still counts.</summary>
    ZoneName = 2,

    /// <summary>The zone of a timestamp, its name and its presence.</summary>
    Zone = 4 | ZoneName,

    /// <summary>The names of a struct's fields, which are then matched by position.</summary>
    FieldNames = 8,

    /// <summary>The extension that makes a nested field read as another type than its storage.</summary>
    Extension = 16,

    /// <summary>That a text of the first type is a binary of the same offsets in the second: the bytes are the same.</summary>
    TextAsBinary = 32,
}

/// <summary>
/// Whether two Arrow types are one: the same layout, unit, zone, decimal width and scale, fixed width and struct field
/// names, at every depth. Apache.Arrow gives its types no equality of their own.
/// </summary>
/// <remarks>
/// Every comparison of types asks here, and what it accepts besides is an <see cref="ArrowTypeFacets"/> it names: a switch
/// of its own forgot a unit, a scale or the element of a map, and two of them answered one question differently.
/// Nullability is no part of a type, nor is the name of a list's, a map's or a union's child, which no reader looks up.
/// </remarks>
public static class ArrowTypeEquality
{
    /// <summary>
    /// Whether the cells of the two fields are of one type and read alike: <see cref="Same(IArrowType, IArrowType, ArrowTypeFacets)"/>
    /// over their types, and the same extension among those a cell is read by. Names, nullability and other metadata are left out.
    /// </summary>
    public static bool Same(Field a, Field b, ArrowTypeFacets ignored = ArrowTypeFacets.None)
        => ReferenceEquals(a, b)
           || ((Ignores(ignored, ArrowTypeFacets.Extension) || SameReading(a, b)) && Same(a.DataType, b.DataType, ignored));

    /// <summary>Whether <paramref name="a"/> and <paramref name="b"/> are one type, <paramref name="ignored"/> left out.</summary>
    public static bool Same(IArrowType a, IArrowType b, ArrowTypeFacets ignored = ArrowTypeFacets.None)
        => ReferenceEquals(a, b) || (a, b) switch
        {
            // Before FixedSizeBinaryType, which every decimal type derives from.
            (Decimal32Type x, Decimal32Type y) => SameDecimal(x.Precision, x.Scale, y.Precision, y.Scale, ignored),
            (Decimal64Type x, Decimal64Type y) => SameDecimal(x.Precision, x.Scale, y.Precision, y.Scale, ignored),
            (Decimal128Type x, Decimal128Type y) => SameDecimal(x.Precision, x.Scale, y.Precision, y.Scale, ignored),
            (Decimal256Type x, Decimal256Type y) => SameDecimal(x.Precision, x.Scale, y.Precision, y.Scale, ignored),
            (FixedSizeBinaryType x, FixedSizeBinaryType y) => x.TypeId == y.TypeId && x.ByteWidth == y.ByteWidth,
            (TimestampType x, TimestampType y) => x.Unit == y.Unit && SameZone(x.Timezone, y.Timezone, ignored),
            (Time32Type x, Time32Type y) => x.Unit == y.Unit,
            (Time64Type x, Time64Type y) => x.Unit == y.Unit,
            (DurationType x, DurationType y) => x.Unit == y.Unit,
            (IntervalType x, IntervalType y) => x.Unit == y.Unit,
            (DictionaryType x, DictionaryType y) => Same(x.IndexType, y.IndexType, ignored) && Same(x.ValueType, y.ValueType, ignored),
            (MapType x, MapType y) => Same(x.KeyField, y.KeyField, ignored) && Same(x.ValueField, y.ValueField, ignored),
            (StructType x, StructType y) => SameChildren(x, y, ignored)
                && (Ignores(ignored, ArrowTypeFacets.FieldNames) || x.Fields.Zip(y.Fields).All(p => p.First.Name == p.Second.Name)),
            (UnionType x, UnionType y) => x.Mode == y.Mode && x.TypeIds.SequenceEqual(y.TypeIds) && SameChildren(x, y, ignored),
            (FixedSizeListType x, FixedSizeListType y) => x.ListSize == y.ListSize && SameChildren(x, y, ignored),
            (NestedType x, NestedType y) => x.TypeId == y.TypeId && SameChildren(x, y, ignored),
            (StringType, BinaryType) or (LargeStringType, LargeBinaryType) or (StringViewType, BinaryViewType)
                => Ignores(ignored, ArrowTypeFacets.TextAsBinary),
            _ => a.TypeId == b.TypeId,
        };

    /// <summary>Whether the two fields carry the same metadata, extension and undeclared-decimal mark included.</summary>
    public static bool SameMetadata(Field a, Field b)
    {
        if (!a.HasMetadata || !b.HasMetadata) return a.HasMetadata == b.HasMetadata;
        return a.Metadata.Count == b.Metadata.Count
               && a.Metadata.All(kv => b.Metadata.TryGetValue(kv.Key, out var value) && value == kv.Value);
    }

    // The extensions a cell is read by; any other is read as its storage.
    private static bool SameReading(Field a, Field b)
        => ArrowTypeMap.IsUuid(a) == ArrowTypeMap.IsUuid(b)
           && ArrowTypeMap.IsBool8(a) == ArrowTypeMap.IsBool8(b)
           && ArrowTypeMap.IsOpaque(a) == ArrowTypeMap.IsOpaque(b);

    private static bool SameDecimal(int precision, int scale, int otherPrecision, int otherScale, ArrowTypeFacets ignored)
        => scale == otherScale && (precision == otherPrecision || Ignores(ignored, ArrowTypeFacets.DecimalPrecision));

    private static bool SameZone(string? zone, string? other, ArrowTypeFacets ignored)
    {
        if (Ignores(ignored, ArrowTypeFacets.Zone)) return true;
        if (Ignores(ignored, ArrowTypeFacets.ZoneName)) return string.IsNullOrEmpty(zone) == string.IsNullOrEmpty(other);
        return string.Equals(zone ?? "", other ?? "", StringComparison.Ordinal);
    }

    private static bool SameChildren(NestedType x, NestedType y, ArrowTypeFacets ignored)
        => x.Fields.Count == y.Fields.Count && x.Fields.Zip(y.Fields).All(p => Same(p.First, p.Second, ignored));

    private static bool Ignores(ArrowTypeFacets ignored, ArrowTypeFacets facet) => (ignored & facet) == facet;
}
