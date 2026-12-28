using System.Collections;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DuckDB.NET.Native;
using DuckTypes = DuckDB.NET.Native.NativeMethods.LogicalType;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// The Arrow form the cells of a DuckDB column are rebuilt in when the source sends another type, and the
/// conversion of a value to it: the writers' conversion (<see cref="ColumnConverterFactory"/>), judged against
/// what the column keeps, then what DuckDB's own types add (an ENUM's members, an unsigned HUGEINT, a decimal at
/// its builder's scale). <see cref="ArrowForm"/> lists what a value is converted to: a type it does not name has
/// no form, so one DuckDB adds is refused rather than written from a guess.
/// </summary>
internal sealed class DuckDbCellForm
{
    private readonly DuckDBType _type;
    private readonly Type _clr;
    private readonly int _scale;
    private readonly long? _arrayLength;
    private readonly HashSet<string>? _members;
    private readonly bool _isElement;
    private readonly ColumnKeeps _keeps;
    private readonly DuckDbCellForm? _element;

    // The conversion of a value of each type met, resolved at the first such value and kept: a list's elements, and
    // a column whose caller does not say what its source sends.
    private readonly Dictionary<Type, Func<object, object>> _byType = new();

    private DuckDbCellForm(DuckDBLogicalType type, Field field, bool isElement)
    {
        Field = field;
        _type = DuckTypes.DuckDBGetTypeId(type);
        _clr = ArrowTypeMap.GetClrTypeFromField(field);
        _isElement = isElement;

        if (field.DataType is ListType list)
        {
            using var element = ElementOf(type);
            _element = new DuckDbCellForm(element, list.ValueField, isElement: true);
            _arrayLength = _type == DuckDBType.Array ? DuckTypes.DuckDBArrayVectorGetSize(type) : null;
        }
        if (_type == DuckDBType.Decimal) _scale = DuckTypes.DuckDBDecimalScale(type);
        if (_type == DuckDBType.Enum) _members = MembersOf(type);

        // A DECIMAL keeps its width and scale, a TIMESTAMP, a TIMESTAMPTZ and a TIME count in microseconds. A TIMESTAMP_NS
        // is given the microseconds a timestamp travels at.
        _keeps = _type switch
        {
            DuckDBType.Decimal => new ColumnKeeps(DuckTypes.DuckDBDecimalWidth(type), _scale),
            DuckDBType.TimestampS => new ColumnKeeps(FractionDigits: 0),
            DuckDBType.TimestampMs => new ColumnKeeps(FractionDigits: 3),
            DuckDBType.Timestamp or DuckDBType.TimestampNs or DuckDBType.TimestampTz or DuckDBType.Time => new ColumnKeeps(FractionDigits: 6),
            _ => default
        };
    }

    /// <summary>
    /// The column a rebuilt cell enters. DuckDB reads it as the column's own type, and casts what it has no Arrow
    /// form for without loss: a text to the member of an ENUM, a list to an ARRAY of its length, a moment to the unit of its
    /// column.
    /// </summary>
    public Field Field { get; }

    /// <summary>The form of a column of <paramref name="type"/>, null when no value is converted to it.</summary>
    public static DuckDbCellForm? Of(DuckDBLogicalType type, string column)
        => ArrowForm(type) is { } form ? new DuckDbCellForm(type, ArrowTypeMap.GetField(column, form), isElement: false) : null;

    /// <summary>The type of the elements of a LIST or an ARRAY, which the caller disposes.</summary>
    public static DuckDBLogicalType ElementOf(DuckDBLogicalType list)
        => DuckTypes.DuckDBGetTypeId(list) == DuckDBType.Array
            ? DuckTypes.DuckDBArrayTypeChildType(list)
            : DuckTypes.DuckDBListTypeChildType(list);

    /// <summary>
    /// <paramref name="value"/> as a cell of the column, of the very type its form reads as: nothing is left for
    /// the column's builder to widen. The conversion of the value's type is resolved at its first value.
    /// </summary>
    /// <exception cref="OverflowException">The column does not hold the value.</exception>
    /// <exception cref="LossException">The column holds a part of the value.</exception>
    /// <exception cref="InvalidCastException">A value of this type is not converted to the column's.</exception>
    public object Convert(object value)
    {
        var type = value.GetType();
        if (!_byType.TryGetValue(type, out var convert)) _byType[type] = convert = From(type);
        return convert(value);
    }

    /// <summary>
    /// The conversion of a cell sent as <paramref name="source"/>, which a caller that knows what its source sends
    /// resolves once; it throws as <see cref="Convert"/> does.
    /// </summary>
    public Func<object, object> From(Type source)
    {
        if (_element is not null) return Elements;

        var exact = ColumnConverterFactory.Build(source, _clr, Field.Name, _keeps);
        var convert = _isElement ? exact : CompositeCellJson.Wrap(exact, _clr);
        return value =>
        {
            object? converted;
            try { converted = convert(value); }
            catch (ValueNotKeptException) { throw new LossException(); }
            catch (Exception ex) when (ex is not OverflowException) { converted = value; }

            converted = (converted, _type) switch
            {
                (Int128 number, DuckDBType.UnsignedHugeInt) => checked((UInt128)number),
                (decimal number, DuckDBType.Decimal) => DecimalWidth.Keeps(number, _scale) ? DecimalWidth.ForBuilder(number, _scale) : throw new LossException(),
                (string member, DuckDBType.Enum) when !_members!.Contains(member) => throw new OverflowException(),
                _ => converted
            };
            if (converted?.GetType() != _clr) throw new InvalidCastException();
            return converted;
        };
    }

    /// <summary>What <see cref="From"/> makes of the cells of <paramref name="sent"/>.</summary>
    public ColumnConversion Judge(Field sent)
    {
        if (_element is not null)
        {
            if (sent.DataType is not ListType list) return ColumnConversion.None;
            var element = _element.Judge(list.ValueField);
            return _arrayLength is not null && element == ColumnConversion.Whole ? ColumnConversion.ByValue : element;
        }

        if (!_isElement && _clr == typeof(string) && _type != DuckDBType.Enum && CompositeCellJson.IsCompositeField(sent)) return ColumnConversion.Whole;

        var conversion = ColumnConverterFactory.ConversionOf(ArrowTypeMap.GetClrTypeFromField(sent), _clr, _keeps);
        return _type is DuckDBType.Enum or DuckDBType.UnsignedHugeInt && conversion == ColumnConversion.Whole ? ColumnConversion.ByValue : conversion;
    }

    /// <summary>
    /// Whether no value of a source is written to a column of <paramref name="type"/>: a composite, and a list of composites, of
    /// lists or of bytes, for which no source column is taken (<see cref="DuckDbColumns.ListElementOf"/>), so the run ends before
    /// it reads a row.
    /// </summary>
    public static bool IsUnwritable(DuckDBLogicalType type)
    {
        if (DuckTypes.DuckDBGetTypeId(type) is not (DuckDBType.List or DuckDBType.Array)) return IsComposite(type);

        using var element = ElementOf(type);
        return IsComposite(element) || DuckTypes.DuckDBGetTypeId(element) is DuckDBType.List or DuckDBType.Array or DuckDBType.Blob;
    }

    private static bool IsComposite(DuckDBLogicalType type)
        => DuckTypes.DuckDBGetTypeId(type) is DuckDBType.Struct or DuckDBType.Map or DuckDBType.Union;

    /// <summary>What a refusal says of a value past what <paramref name="column"/> holds.</summary>
    public static string NotHeld(TargetConversion.Column column)
        => $"Column '{column.SourceName}' is {column.Target.NativeType} and cannot hold a value of the source.";

    /// <summary>A conversion that would round or cut the value.</summary>
    public sealed class LossException : Exception;

    private object Elements(object value)
    {
        if (value is string or byte[] or IDictionary || value is not IEnumerable elements) throw new InvalidCastException();

        var converted = new List<object?>();
        foreach (var element in elements) converted.Add(element is null ? null : _element!.Convert(element));
        return _arrayLength is { } length && converted.Count != length ? throw new OverflowException() : converted;
    }

    private static ArrowTypeResult? ArrowForm(DuckDBLogicalType type)
    {
        var id = DuckTypes.DuckDBGetTypeId(type);
        return id switch
        {
            DuckDBType.Decimal => new ArrowTypeResult(new Decimal128Type(DuckTypes.DuckDBDecimalWidth(type), DuckTypes.DuckDBDecimalScale(type))),
            DuckDBType.List or DuckDBType.Array => ListForm(type),
            _ => DuckDbColumns.ReadAs(id) is { } clr ? ArrowTypeMap.GetLogicalType(clr) : null
        };
    }

    // A list of scalars, as the gate takes one from a source: not of lists, nor of bytes.
    private static ArrowTypeResult? ListForm(DuckDBLogicalType list)
    {
        using var element = ElementOf(list);
        return ArrowForm(element) is { ArrowType: not (ListType or BinaryType) } form
            ? new ArrowTypeResult(new ListType(ArrowTypeMap.GetField("item", form)))
            : null;
    }

    private static HashSet<string> MembersOf(DuckDBLogicalType type)
    {
        var members = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0L; i < DuckTypes.DuckDBEnumDictionarySize(type); i++)
            members.Add(DuckTypes.DuckDBEnumDictionaryValue(type, i));
        return members;
    }
}
