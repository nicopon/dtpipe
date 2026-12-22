using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Adapters.Parquet;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using EngineeredWood.Iceberg.Data;
using A = Apache.Arrow.Types;
using Ice = EngineeredWood.Iceberg;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// The correspondence between Iceberg column types and dtpipe's columns, in both directions. An Iceberg type is
/// announced as the Arrow type EngineeredWood reads it as, a UUID tagged and a list's element named as the rest of the
/// pipeline has them; an Arrow field becomes the Iceberg type that holds its values exactly, or is refused.
/// </summary>
/// <remarks>
/// Iceberg has two integer widths, so a narrower one is stored in the next that holds it: every value is kept, and the
/// column reads back wider. Nothing else changes type on the way. A field's Iceberg id is on no batch, read or written: a
/// batch that carried one would be matched by it, not by its name, in another table.
/// </remarks>
internal static class IcebergColumns
{
    // ---- Iceberg to dtpipe ---------------------------------------------------------------------------------------

    /// <exception cref="NotSupportedException">A column's type has no dtpipe column type. It names the column.</exception>
    public static Schema ToArrowSchema(Ice.Schema schema) => new(schema.Fields.Select(ToArrowField), null);

    /// <summary>The field a column is announced as.</summary>
    /// <exception cref="NotSupportedException">The column's type has no dtpipe column type. It names the column.</exception>
    public static Field ToArrowField(Ice.NestedField column)
    {
        if (Unreadable(column.Type) is { } what)
            throw new NotSupportedException($"Iceberg column '{column.Name}' is of type {Spell(column.Type)}, and dtpipe has no column type for {what}.");
        return Announce(column.Name, column.Type, !column.IsRequired);
    }

    private static Field Announce(string name, Ice.IcebergType type, bool nullable) => type switch
    {
        Ice.UuidType => ArrowTypeMapper.GetField(name, typeof(Guid), nullable),
        Ice.ListType list => new Field(name, new A.ListType(Announce("item", list.ElementType, !list.ElementRequired)), nullable),
        Ice.MapType map => new Field(name, new A.MapType(
            Announce("key", map.KeyType, false), Announce("value", map.ValueType, !map.ValueRequired)), nullable),
        Ice.StructType structure => new Field(name, new A.StructType(
            structure.Fields.Select(f => Announce(f.Name, f.Type, !f.IsRequired)).ToList()), nullable),
        _ => new Field(name, IcebergArrowSchema.ToArrowType(type), nullable)
    };

    /// <summary>
    /// <paramref name="type"/> with no Iceberg id on any field below it, so that a batch is matched to a table by the names
    /// alone, at any depth: a server numbers the fields of a table it creates itself.
    /// </summary>
    public static A.IArrowType WithoutIds(A.IArrowType type)
        => ParquetArrays.With(type, field => new Field(field.Name, WithoutIds(field.DataType), field.IsNullable));

    // What the type holds, at any depth, that dtpipe has no reading of. A geometry's bytes would lose its reference system.
    private static string? Unreadable(Ice.IcebergType type) => type switch
    {
        Ice.VariantType => "a variant",
        Ice.GeometryType or Ice.GeographyType => "a shape",
        Ice.UnknownType => "an unknown type",
        Ice.StructType { Fields.Count: 0 } => "a struct with no field",
        Ice.StructType structure => structure.Fields.Select(f => Unreadable(f.Type)).FirstOrDefault(what => what is not null),
        Ice.ListType list => Unreadable(list.ElementType),
        Ice.MapType map => Unreadable(map.KeyType) ?? Unreadable(map.ValueType),
        _ => null
    };

    /// <summary>A type as Iceberg's documentation and engines write it.</summary>
    public static string Spell(Ice.IcebergType type) => type switch
    {
        Ice.BooleanType => "boolean",
        Ice.IntegerType => "int",
        Ice.LongType => "long",
        Ice.FloatType => "float",
        Ice.DoubleType => "double",
        Ice.DecimalType d => $"decimal({d.Precision}, {d.Scale})",
        Ice.DateType => "date",
        Ice.TimeType => "time",
        Ice.TimestampType => "timestamp",
        Ice.TimestamptzType => "timestamptz",
        Ice.TimestampNsType => "timestamp_ns",
        Ice.TimestamptzNsType => "timestamptz_ns",
        Ice.StringType => "string",
        Ice.UuidType => "uuid",
        Ice.BinaryType => "binary",
        Ice.FixedType f => $"fixed[{f.Length}]",
        Ice.ListType list => $"list<{Spell(list.ElementType)}>",
        Ice.MapType map => $"map<{Spell(map.KeyType)}, {Spell(map.ValueType)}>",
        Ice.StructType structure => $"struct<{string.Join(", ", structure.Fields.Select(f => $"{f.Name}: {Spell(f.Type)}"))}>",
        _ => type.GetType().Name.Replace("Type", "").ToLowerInvariant()
    };

    // ---- dtpipe to Iceberg ---------------------------------------------------------------------------------------

    /// <summary>The columns of a new table, every one optional, each field under an id of its own.</summary>
    /// <exception cref="NotSupportedException">A column's type has no Iceberg type.</exception>
    public static Ice.Schema NewSchema(Schema source)
    {
        var last = 0;
        return new Ice.Schema(0, Numbered(source.FieldsList.Select(f => new Ice.NestedField(0, f.Name, TypeOf(f), false)).ToList()));

        List<Ice.NestedField> Numbered(IReadOnlyList<Ice.NestedField> fields)
        {
            var ids = fields.Select(_ => ++last).ToList();
            return fields.Select((f, i) => f with { Id = ids[i], Type = NumberedType(f.Type) }).ToList();
        }

        Ice.IcebergType NumberedType(Ice.IcebergType type)
        {
            switch (type)
            {
                case Ice.StructType structure:
                    return new Ice.StructType(Numbered(structure.Fields));
                case Ice.ListType list:
                    var element = ++last;
                    return new Ice.ListType(element, NumberedType(list.ElementType), list.ElementRequired);
                case Ice.MapType map:
                    var (key, value) = (++last, ++last);
                    return new Ice.MapType(key, NumberedType(map.KeyType), value, NumberedType(map.ValueType), map.ValueRequired);
                default:
                    return type;
            }
        }
    }

    /// <summary>The Iceberg type that holds the values of <paramref name="field"/>, its nested fields under no id.</summary>
    /// <exception cref="NotSupportedException">The field's type has no Iceberg type.</exception>
    public static Ice.IcebergType TypeOf(Field field)
    {
        // An extension's storage says nothing of its meaning, so it is read first.
        if (ArrowTypeMap.IsBool8(field)) return new Ice.BooleanType();
        if (ArrowTypeMap.IsUuid(field)) return new Ice.UuidType();
        if (ArrowExtensionInfo.TryRead(field, out var extension))
            throw Refused(field.Name, $"the Arrow extension type {extension.Name}");

        return field.DataType switch
        {
            A.BooleanType => new Ice.BooleanType(),
            A.Int8Type or A.Int16Type or A.Int32Type or A.UInt8Type or A.UInt16Type => new Ice.IntegerType(),
            A.Int64Type or A.UInt32Type => new Ice.LongType(),
            A.FloatType => new Ice.FloatType(),
            A.DoubleType => new Ice.DoubleType(),
            A.Decimal32Type or A.Decimal64Type or A.Decimal128Type or A.Decimal256Type => DecimalOf(field),
            A.StringType => new Ice.StringType(),
            A.BinaryType => new Ice.BinaryType(),
            A.FixedSizeBinaryType fixedSize => new Ice.FixedType(fixedSize.ByteWidth),
            A.Date32Type => new Ice.DateType(),
            A.Time32Type or A.Time64Type => new Ice.TimeType(),
            A.TimestampType { Unit: not A.TimeUnit.Nanosecond } moments =>
                string.IsNullOrEmpty(moments.Timezone) ? new Ice.TimestampType() : new Ice.TimestamptzType(),
            A.MapType map => new Ice.MapType(0, TypeOf(map.KeyField), 0, TypeOf(map.ValueField), false),
            A.ListType list => new Ice.ListType(0, TypeOf(list.ValueField), false),
            A.StructType { Fields.Count: > 0 } structure => new Ice.StructType(
                structure.Fields.Select(f => new Ice.NestedField(0, f.Name, TypeOf(f), false)).ToList()),
            _ => throw Refused(field.Name, ArrowTypeMap.Spell(field.DataType))
        };
    }

    // A decimal that declared no width is written at the width it arrives with.
    private static Ice.DecimalType DecimalOf(Field field)
    {
        var (precision, scale) = ArrowTypeMap.IsUndeclaredDecimal(field)
            ? (ArrowTypeMap.DefaultDecimalType.Precision, ArrowTypeMap.DefaultDecimalType.Scale)
            : ((A.FixedSizeBinaryType)field.DataType) switch
            {
                A.Decimal32Type d => (d.Precision, d.Scale),
                A.Decimal64Type d => (d.Precision, d.Scale),
                A.Decimal128Type d => (d.Precision, d.Scale),
                A.Decimal256Type d => (d.Precision, d.Scale),
                _ => throw new ArgumentOutOfRangeException(nameof(field))
            };
        return precision is >= 1 and <= 38 && scale >= 0 && scale <= precision
            ? new Ice.DecimalType(precision, scale)
            : throw Refused(field.Name, $"decimal({precision}, {scale})");
    }

    private static NotSupportedException Refused(string column, string what)
        => new($"Column '{column}' is {what}, which an Iceberg table cannot hold.");

    /// <summary>Whether two types hold the same values under the same names, whatever the ids and the nullability of their fields.</summary>
    public static bool SameType(Ice.IcebergType a, Ice.IcebergType b) => (a, b) switch
    {
        (Ice.ListType x, Ice.ListType y) => SameType(x.ElementType, y.ElementType),
        (Ice.MapType x, Ice.MapType y) => SameType(x.KeyType, y.KeyType) && SameType(x.ValueType, y.ValueType),
        (Ice.StructType x, Ice.StructType y) => x.Fields.Count == y.Fields.Count
            && x.Fields.Zip(y.Fields).All(p => p.First.Name == p.Second.Name && SameType(p.First.Type, p.Second.Type)),
        _ => a == b
    };

    /// <summary>
    /// Whether two tables have the same columns: the same names and types in the same order, at every depth, each taking a
    /// null where the other does. The ids and the comments are not compared.
    /// </summary>
    public static bool SameColumns(IReadOnlyList<Ice.NestedField> a, IReadOnlyList<Ice.NestedField> b)
    {
        return a.Count == b.Count && a.Zip(b).All(p =>
            p.First.Name == p.Second.Name && p.First.IsRequired == p.Second.IsRequired && Same(p.First.Type, p.Second.Type));

        static bool Same(Ice.IcebergType a, Ice.IcebergType b) => (a, b) switch
        {
            (Ice.ListType x, Ice.ListType y) => x.ElementRequired == y.ElementRequired && Same(x.ElementType, y.ElementType),
            (Ice.MapType x, Ice.MapType y) => x.ValueRequired == y.ValueRequired && Same(x.KeyType, y.KeyType) && Same(x.ValueType, y.ValueType),
            (Ice.StructType x, Ice.StructType y) => SameColumns(x.Fields, y.Fields),
            _ => a == b
        };
    }

    /// <summary>The columns an Iceberg writer refuses, each with the types it accepts in its place.</summary>
    public static IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema)
        => ColumnTypeRefusals.Collect(schema, field => Writes(field) ? null : AcceptedInstead(field));

    // A column is taken when Iceberg has a type for it and its cells convert into that type's column: the conversion the
    // batches go through is the one asked, so the gate never accepts what the first batch would refuse.
    private static bool Writes(Field field)
    {
        if (!ParquetColumnWriting.Writes(field)) return false;
        try
        {
            _ = new IcebergColumnWriting(field, new Ice.NestedField(0, field.Name, TypeOf(field), false));
            return true;
        }
        catch (Exception ex) when (ex is NotSupportedException or ColumnTypeRefusedException)
        {
            return false;
        }
    }

    private static IReadOnlyList<A.IArrowType> AcceptedInstead(Field field)
    {
        if (ArrowExtensionInfo.TryRead(field, out _))
            return ColumnTypeRefusals.WideInteger(field) ?? [A.StringType.Default];

        return field.DataType switch
        {
            A.UInt64Type => ColumnTypeRefusals.SignedHolding(field.DataType),
            A.Decimal256Type d => [new A.Decimal128Type(38, Math.Clamp(d.Scale, 0, 38)), A.StringType.Default],
            A.TimestampType ts => [new A.TimestampType(A.TimeUnit.Microsecond, ts.Timezone)],
            A.Date64Type => [A.Date32Type.Default],
            A.FixedSizeListType list => [new A.ListType(list.ValueField)],
            _ => [A.StringType.Default]
        };
    }
}

/// <summary>
/// How the cells of one source column become the cells of a table's column: rebuilt or read under the column's announced
/// field by <see cref="ParquetColumnWriting"/>, which judges each value, then under the plain Arrow type EngineeredWood
/// matches to the Iceberg one, which takes no extension type.
/// </summary>
internal sealed class IcebergColumnWriting
{
    private readonly ParquetColumnWriting _writing;
    private readonly A.IArrowType _type;

    /// <exception cref="ColumnTypeRefusedException">The cells arrive in a form that does not convert into the column.</exception>
    public IcebergColumnWriting(Field received, Ice.NestedField column)
    {
        _writing = ParquetColumnWriting.Of(received, new PipeColumnInfo(IcebergColumns.ToArrowField(column with { IsRequired = false })));
        _type = IcebergColumns.WithoutIds(IcebergArrowSchema.ToArrowType(column.Type));
        Field = new Field(column.Name, _type, true);
    }

    /// <summary>The column of a batch as it is handed to the table's writer: matched by its name, since it carries no id.</summary>
    public Field Field { get; }

    /// <summary>
    /// The cells under the table's type. Nothing of <paramref name="array"/> is taken: what is built goes into
    /// <paramref name="built"/>, and both must outlive the result.
    /// </summary>
    /// <exception cref="Apache.Arrow.Serialization.ArrowValueException">A cell does not fit the column. It names the column.</exception>
    public IArrowArray Write(IArrowArray array, List<IDisposable> built)
        => ParquetArrays.Retyped(_writing.Write(array, built), _type);
}
