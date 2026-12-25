using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DeltaLake;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// The correspondence between Delta column types and dtpipe's columns, in both directions. A Delta type becomes the CLR
/// type that stands for it and goes to Arrow through <see cref="ArrowTypeMapper"/>; an Arrow field becomes the Delta
/// type that holds its values exactly, or is refused, naming the column and the way out. Nothing is converted on the
/// way: a type the other side cannot hold is refused, never narrowed or reinterpreted.
/// </summary>
/// <remarks>
/// A zone-less timestamp maps to <c>timestamp_ntz</c>, the type that holds it as it is. Whether a writer creates such
/// a column, refuses it or writes it as an instant is the writer's decision, made above this mapping.
/// </remarks>
internal static class DeltaColumns
{
    /// <summary>The characters Spark refuses in a column name without column mapping.</summary>
    private const string ReservedNameCharacters = " ,;{}()\n\t=";

    public static Schema ToArrowSchema(DeltaStructType schema) => new(schema.Fields.Select(ToArrowField), null);

    public static IReadOnlyList<PipeColumnInfo> ToPipeColumns(DeltaStructType schema)
        => ArrowSchemaFactory.ToPipeColumns(ToArrowSchema(schema));

    /// <exception cref="NotSupportedException">The column's type has no dtpipe column type.</exception>
    public static Field ToArrowField(DeltaStructField column)
    {
        var (clrType, precision, scale) = ClrShape(column.Name, column.Type, inArray: false);
        return ArrowTypeMapper.GetField(column.Name, clrType, column.Nullable, precision, scale);
    }

    /// <summary>The element type a list column holds, or null for a column that is no list.</summary>
    /// <exception cref="NotSupportedException">The column's type has no dtpipe column type.</exception>
    public static Type? ListElementOf(DeltaStructField column)
        => column.Type is DeltaArrayType ? ClrShape(column.Name, column.Type, inArray: false).ClrType.GetGenericArguments()[0] : null;

    // The element types of a list column the reader of a Delta table takes: numbers, booleans, dates, timestamps, text and binary.
    private static readonly HashSet<Type> ReadableListItems =
    [
        typeof(bool), typeof(short), typeof(int), typeof(long), typeof(float), typeof(double), typeof(decimal),
        typeof(DateTime), typeof(DateTimeOffset), typeof(DateOnly), typeof(string), typeof(byte[]),
    ];

    /// <summary>Whether a list column of <paramref name="element"/> values is one the reader of a Delta table takes.</summary>
    internal static bool ReadsListOf(Type element) => ReadableListItems.Contains(Nullable.GetUnderlyingType(element) ?? element);

    private static (Type ClrType, int? Precision, int? Scale) ClrShape(string column, DeltaType type, bool inArray)
    {
        switch (type)
        {
            case DeltaPrimitiveType primitive when PrimitiveClrType(primitive.Name) is { } clr:
                return (clr, null, null);

            case DeltaDecimalType { Precision: >= 1 and <= 38 } d when d.Scale >= 0 && d.Scale <= d.Precision:
                return (typeof(decimal), d.Precision, d.Scale);

            case DeltaArrayType array when !inArray:
                var (element, precision, scale) = ClrShape(column, array.ElementType, inArray: true);
                return (typeof(List<>).MakeGenericType(element), precision, scale);

            default:
                throw new NotSupportedException(
                    $"Delta column '{column}' is of type {(inArray ? "array of " : "")}{type.Spell()}, which dtpipe has no column type for.");
        }
    }

    private static Type? PrimitiveClrType(string name) => name switch
    {
        "boolean" => typeof(bool),
        "byte" => typeof(sbyte),
        "short" => typeof(short),
        "integer" => typeof(int),
        "long" => typeof(long),
        "float" => typeof(float),
        "double" => typeof(double),
        "string" => typeof(string),
        "binary" => typeof(byte[]),
        "date" => typeof(DateOnly),
        // An instant, stored adjusted to UTC.
        "timestamp" => typeof(DateTimeOffset),
        // A wall clock with no zone.
        "timestamp_ntz" => typeof(DateTime),
        _ => null
    };

    /// <summary>The Delta schema that holds <paramref name="columns"/>, read through their Arrow fields.</summary>
    public static DeltaStructType FromPipeColumns(IReadOnlyList<PipeColumnInfo> columns)
        => FromArrowSchema(ArrowSchemaFactory.Create(columns));

    /// <exception cref="NotSupportedException">
    /// A column's type has no Delta type, or a column's name is one Delta cannot hold without column mapping.
    /// </exception>
    public static DeltaStructType FromArrowSchema(Schema schema)
    {
        if (RefuseNames(schema) is [var first, ..])
            throw new NotSupportedException($"Column '{first.Column}' {first.Reason}");

        var fields = new List<DeltaStructField>(schema.FieldsList.Count);
        foreach (var field in schema.FieldsList)
            fields.Add(new DeltaStructField(field.Name, DeltaTypeOf(field.Name, field, inArray: false), field.IsNullable));
        return new DeltaStructType(fields);
    }

    /// <summary>
    /// The columns whose name a Delta table without column mapping cannot hold: one with a character Spark refuses,
    /// an empty one, and the second of two names that differ only by case. Each reason follows the column's name.
    /// </summary>
    public static IReadOnlyList<TargetRefusal> RefuseNames(Schema schema)
    {
        var refusals = new List<TargetRefusal>();
        var seen = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var field in schema.FieldsList)
        {
            if (field.Name.IndexOfAny(ReservedNameCharacters.ToCharArray()) >= 0 || field.Name.Length == 0)
                refusals.Add(new TargetRefusal(field.Name,
                    "cannot be a Delta column name: without column mapping, a name holds none of the characters " +
                    "space , ; { } ( ) = tab and newline. Rename it in --sql (… AS new_name)."));
            else if (!seen.TryAdd(field.Name, field.Name))
                refusals.Add(new TargetRefusal(field.Name,
                    $"differs from '{seen[field.Name]}' only by case, which a Delta table cannot tell apart. " +
                    "Rename one in --sql (… AS new_name)."));
        }
        return refusals;
    }

    /// <summary>The Delta type that holds the values of <paramref name="field"/>, its name left unjudged.</summary>
    /// <exception cref="NotSupportedException">The field's type has no Delta type.</exception>
    public static DeltaType TypeOf(Field field) => DeltaTypeOf(field.Name, field, inArray: false);

    /// <summary>
    /// The columns a Delta writer refuses, each with the types it accepts in its place: a type Delta has no type for,
    /// and a list whose element the writer has no form for (it writes a list of a number, a boolean, a text or a
    /// binary only). A zone-less timestamp is not refused here: whether it is written, and as what, depends on the
    /// option the writer was given and on the table it goes to.
    /// </summary>
    public static IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema)
        => ColumnTypeRefusals.Collect(schema, field => Writes(field) ? null : AcceptedInstead(field));

    private static bool Writes(Field field)
    {
        try
        {
            TypeOf(field);
        }
        catch (NotSupportedException)
        {
            return false;
        }

        return field.DataType is not NestedType nested
               || (nested is ListType && !ArrowExtensionInfo.TryRead(nested.Fields[0], out _)
                   && nested.Fields[0].DataType is Int16Type or Int32Type or Int64Type or FloatType or DoubleType or BooleanType or Decimal128Type or StringType or BinaryType);
    }

    /// <summary>The types a refused column is accepted as, the one that keeps its values most closely first.</summary>
    private static IReadOnlyList<IArrowType> AcceptedInstead(Field field)
    {
        if (ArrowExtensionInfo.TryRead(field, out _))
            return ColumnTypeRefusals.WideInteger(field) ?? [StringType.Default];

        return field.DataType switch
        {
            UInt8Type or UInt16Type or UInt32Type or UInt64Type => ColumnTypeRefusals.SignedHolding(field.DataType),
            Decimal256Type d => [new Decimal128Type(38, Math.Min(d.Scale, 38)), StringType.Default],
            TimestampType ts => [new TimestampType(TimeUnit.Microsecond, ts.Timezone)],
            Date64Type => [Date32Type.Default],
            _ => [StringType.Default]
        };
    }

    private static DeltaType DeltaTypeOf(string column, Field field, bool inArray)
    {
        // An extension's storage says nothing of its meaning, so it is read first; a bool8 tag means a boolean over int8 alone.
        if (ArrowTypeMap.IsBool8(field)) return new DeltaPrimitiveType("boolean");
        if (ArrowExtensionInfo.TryRead(field, out var extension))
        {
            if (extension.Is("arrow.uuid"))
                throw Refused(column, "a UUID", "Delta has no UUID type: cast it to text, CAST(… AS VARCHAR)");
            throw Refused(column, $"the Arrow extension type {extension.Name}", "Delta has no type for it: cast it to one it has");
        }

        switch (field.DataType)
        {
            case BooleanType: return new DeltaPrimitiveType("boolean");
            case Int8Type: return new DeltaPrimitiveType("byte");
            case Int16Type: return new DeltaPrimitiveType("short");
            case Int32Type: return new DeltaPrimitiveType("integer");
            case Int64Type: return new DeltaPrimitiveType("long");
            case UInt8Type or UInt16Type or UInt32Type or UInt64Type:
                throw Refused(column, $"an unsigned integer ({ArrowTypeMap.Spell(field.DataType)})",
                    "Delta has no unsigned integer: cast it to a signed type that holds it, CAST(… AS BIGINT) or a DECIMAL");
            case FloatType: return new DeltaPrimitiveType("float");
            case DoubleType: return new DeltaPrimitiveType("double");
            case Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type:
                return DecimalOf(column, field);
            case StringType or LargeStringType: return new DeltaPrimitiveType("string");
            case BinaryType or LargeBinaryType or FixedSizeBinaryType: return new DeltaPrimitiveType("binary");
            case Date32Type: return new DeltaPrimitiveType("date");
            case TimestampType { Unit: TimeUnit.Nanosecond }:
                throw Refused(column, "a timestamp in nanoseconds",
                    "Delta stops at the microsecond: truncate it, for example CAST(… AS TIMESTAMP) in DuckDB");
            case TimestampType ts:
                return new DeltaPrimitiveType(string.IsNullOrEmpty(ts.Timezone) ? "timestamp_ntz" : "timestamp");
            case Time32Type or Time64Type:
                throw Refused(column, "a time of day", "Delta has no time type: cast it to text, CAST(… AS VARCHAR)");
            case ListType or LargeListType or FixedSizeListType when !inArray:
                var item = ((NestedType)field.DataType).Fields[0];
                return new DeltaArrayType(DeltaTypeOf(column, item, inArray: true), item.IsNullable);
            default:
                throw Refused(column, inArray ? $"a list of {ArrowTypeMap.Spell(field.DataType)}" : ArrowTypeMap.Spell(field.DataType),
                    "Delta has no type for it here: project it in --sql to a type it has, for example to text");
        }
    }

    private static DeltaDecimalType DecimalOf(string column, Field field)
    {
        // A decimal that declared no width is written at the width it arrives with.
        var (precision, scale) = ArrowTypeMap.IsUndeclaredDecimal(field)
            ? (ArrowTypeMap.DefaultDecimalType.Precision, ArrowTypeMap.DefaultDecimalType.Scale)
            : field.DataType switch
            {
                Decimal32Type d => (d.Precision, d.Scale),
                Decimal64Type d => (d.Precision, d.Scale),
                Decimal128Type d => (d.Precision, d.Scale),
                Decimal256Type d => (d.Precision, d.Scale),
                _ => throw new ArgumentOutOfRangeException(nameof(field))
            };

        if (precision > 38)
            throw Refused(column, $"decimal({precision}, {scale})",
                "Delta holds 38 digits at most: cast it to a DECIMAL of 38 digits or fewer, or to text");
        if (scale < 0 || scale > precision)
            throw Refused(column, $"decimal({precision}, {scale})",
                "Delta holds a scale between 0 and the precision: cast it to such a DECIMAL");
        return new DeltaDecimalType(precision, scale);
    }

    private static NotSupportedException Refused(string column, string what, string wayOut)
        => new($"Column '{column}' is {what}, which a Delta table cannot hold. {wayOut}.");
}
