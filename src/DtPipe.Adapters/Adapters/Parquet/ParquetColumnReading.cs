using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Infrastructure.Arrow;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Parquet.Schema;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// How one top-level column of a Parquet file becomes the column dtpipe announces: the field EngineeredWood reads it as,
/// to the field the rest of the pipeline knows, and what the cells go through to match. EngineeredWood's types never leave
/// this folder, and a column no type of ours can read is refused here, naming the column, when the file opens.
/// </summary>
internal sealed class ParquetColumnReading
{
    private enum How { AsRead, Retyped, Rebuilt, Nulls }

    private readonly How _how;
    private readonly Field _stored;
    private readonly bool _judges;

    private ParquetColumnReading(How how, Field stored, Field announced)
    {
        _how = how;
        _stored = stored;
        Announced = announced;
        _judges = HeldCells.Judges(announced.DataType);
    }

    /// <summary>The field the column is announced as.</summary>
    public Field Announced { get; }

    /// <summary>The reading of <paramref name="column"/>, which EngineeredWood reads as <paramref name="stored"/>.</summary>
    /// <exception cref="NotSupportedException">The column holds a type this reader cannot read. It names the column.</exception>
    public static ParquetColumnReading Of(SchemaNode column, Field stored)
    {
        if (Unreadable(column) is { } what) throw Refused(column.Name, what);

        // A column with no value at all has no type of its own to read: it keeps its physical one, as nulls.
        if (stored.DataType is Apache.Arrow.Types.NullType && column.IsLeaf && NullsOf(column.Element) is { } physical)
            return new ParquetColumnReading(How.Nulls, stored, new Field(stored.Name, physical, true));

        var announced = Announce(stored);
        if (!ArrowTypeMap.HasValueReading(announced.DataType))
            throw Refused(column.Name, ArrowTypeMap.Spell(announced.DataType));

        var rebuilt = HoldsDecimal256(stored.DataType);
        if (rebuilt && HoldsMap(stored.DataType))
            throw Refused(column.Name, "a map next to a decimal of more than 38 digits");

        return new ParquetColumnReading(
            rebuilt ? How.Rebuilt : ReferenceEquals(announced.DataType, stored.DataType) ? How.AsRead : How.Retyped,
            stored, announced);
    }

    /// <summary>
    /// The cells of the column as announced. It takes <paramref name="array"/>: what it returns holds its buffers,
    /// and a refusal disposes whatever is left.
    /// </summary>
    /// <exception cref="Apache.Arrow.Serialization.ArrowValueException">A cell does not fit its type. It names the column.</exception>
    public IArrowArray Read(IArrowArray array)
    {
        IArrowArray read;
        switch (_how)
        {
            case How.Nulls:
                var length = array.Length;
                array.Dispose();
                var nulls = ArrowTypeMap.CompileAppender(Announced);
                nulls.Reserve(length);
                for (var row = 0; row < length; row++) nulls.AppendNull();
                return nulls.Build();
            case How.Retyped:
                read = ParquetArrays.Retyped(array, Announced.DataType);
                break;
            case How.Rebuilt:
                try { read = ParquetArrays.Rebuilt(array, _stored, Announced); }
                catch
                {
                    array.Dispose();
                    throw;
                }
                break;
            default:
                read = array;
                break;
        }

        if (!_judges) return read;
        try
        {
            HeldCells.Require(read, Announced.Name);
            return read;
        }
        catch
        {
            read.Dispose();
            throw;
        }
    }

    private static NotSupportedException Refused(string column, string what) => new(
        $"Parquet column '{column}' is {what}, which this reader cannot read. " +
        "Read it through DuckDB instead, for example with --sql over read_parquet.");

    // What the type has in the file, at any depth, that no type of ours reads.
    private static string? Unreadable(SchemaNode node)
    {
        var element = node.Element;
        if (element.ConvertedType == ConvertedType.Interval) return "an interval";
        if (element.LogicalType is LogicalType.VariantType) return "a variant";
        if (element.Type.HasValue && (element.LogicalType as LogicalType.DecimalType)?.Precision is > 76
            || element.ConvertedType == ConvertedType.Decimal && element.Precision is > 76)
            return "a decimal of more than 76 digits";

        // DuckDB's union: a group whose first child is the tag, a leaf of no name annotated as an unsigned byte.
        if (node.Children is [{ IsLeaf: true, Name: "" } tag, ..] && IsUnsignedByte(tag.Element)) return "a union";

        foreach (var child in node.Children)
            if (Unreadable(child) is { } what) return what;
        return null;
    }

    private static bool IsUnsignedByte(SchemaElement element)
        => element.ConvertedType == ConvertedType.Uint8 || element.LogicalType is LogicalType.IntType { BitWidth: 8, IsSigned: false };

    // The type of a column of nulls, from the physical type the file gives it.
    private static IArrowType? NullsOf(SchemaElement element) => element.Type switch
    {
        PhysicalType.Boolean => BooleanType.Default,
        PhysicalType.Int32 => Int32Type.Default,
        PhysicalType.Int64 => Int64Type.Default,
        PhysicalType.Float => FloatType.Default,
        PhysicalType.Double => DoubleType.Default,
        PhysicalType.ByteArray => BinaryType.Default,
        PhysicalType.FixedLenByteArray when element.TypeLength is { } width => new FixedSizeBinaryType(width),
        _ => null
    };

    private static Field Announce(Field field)
    {
        // A UUID is a fixed-size binary tagged on its field, and a decimal past 38 digits travels at the default width,
        // marked with the width the file declares.
        if (field.DataType is GuidType) return ArrowTypeMapper.GetField(field.Name, typeof(Guid), field.IsNullable);
        if (field.DataType is Decimal256Type decimals)
            return ArrowTypeMapper.GetField(field.Name, typeof(decimal), field.IsNullable, decimals.Precision, decimals.Scale);

        var type = AnnounceType(field.DataType);
        var metadata = WithoutFieldId(field);
        return ReferenceEquals(type, field.DataType) && ReferenceEquals(metadata, field.Metadata)
            ? field
            : new Field(field.Name, type, field.IsNullable, metadata);
    }

    private static IArrowType AnnounceType(IArrowType type)
    {
        switch (type)
        {
            // EngineeredWood reads the zone the file's own Arrow schema names, which a writer may have left empty: an
            // instant is announced in UTC, whatever zone it was written with.
            case TimestampType { Timezone: not null } moments:
                if (string.IsNullOrEmpty(moments.Timezone)) return new TimestampType(moments.Unit, (string?)null);
                return moments.Timezone == "UTC" ? type : new TimestampType(moments.Unit, "UTC");
            case MapType:
                return ParquetArrays.With(type, Announce);
            case ListType list:
                {
                    var element = Rename(Announce(list.ValueField), "item");
                    return ReferenceEquals(element, list.ValueField) ? type : new ListType(element);
                }
            default:
                return ParquetArrays.With(type, Announce);
        }
    }

    private static Field Rename(Field field, string name)
        => field.Name == name ? field : new Field(name, field.DataType, field.IsNullable, field.Metadata);

    // The identifier EngineeredWood puts on a field is its own: nothing downstream reads it.
    private static IEnumerable<KeyValuePair<string, string>>? WithoutFieldId(Field field)
    {
        if (field.Metadata is null || !field.Metadata.ContainsKey("PARQUET:field_id")) return field.Metadata;
        var kept = field.Metadata.Where(pair => pair.Key != "PARQUET:field_id").ToList();
        return kept.Count == 0 ? null : kept;
    }

    private static bool HoldsDecimal256(IArrowType type) => type switch
    {
        Decimal256Type => true,
        MapType map => HoldsDecimal256(map.KeyField.DataType) || HoldsDecimal256(map.ValueField.DataType),
        ListType list => HoldsDecimal256(list.ValueDataType),
        FixedSizeListType list => HoldsDecimal256(list.ValueDataType),
        StructType structure => structure.Fields.Any(f => HoldsDecimal256(f.DataType)),
        _ => false
    };

    private static bool HoldsMap(IArrowType type) => type switch
    {
        MapType => true,
        ListType list => HoldsMap(list.ValueDataType),
        FixedSizeListType list => HoldsMap(list.ValueDataType),
        StructType structure => structure.Fields.Any(f => HoldsMap(f.DataType)),
        _ => false
    };
}
