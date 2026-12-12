using System.Collections;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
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

        // A DECIMAL keeps its width and scale, a TIMESTAMP, a TIMESTAMPTZ and a TIME count in microseconds.
        _keeps = _type switch
        {
            DuckDBType.Decimal => new ColumnKeeps(DuckTypes.DuckDBDecimalWidth(type), _scale),
            DuckDBType.Timestamp or DuckDBType.TimestampTz or DuckDBType.Time => new ColumnKeeps(FractionDigits: 6),
            _ => default
        };
    }

    /// <summary>
    /// The column a rebuilt cell enters. DuckDB reads it as the column's own type, and casts what it has no Arrow
    /// form for without loss: a text to the member of an ENUM, a list to an ARRAY of its length.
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
        var convert = _isElement ? exact : CompositeCellJson.Wrap(exact);
        return value =>
        {
            object? converted;
            try { converted = value is double or float && _type == DuckDBType.Decimal ? IntoDecimal(value) : convert(value); }
            catch (ValueNotKeptException) { throw new LossException(); }
            catch (Exception ex) when (ex is not OverflowException) { converted = value; }

            converted = (converted, _type) switch
            {
                (Int128 number, DuckDBType.UnsignedHugeInt) => checked((UInt128)number),
                (decimal number, DuckDBType.Decimal) when value is double or float => number,
                (decimal number, DuckDBType.Decimal) => DecimalWidth.Keeps(number, _scale) ? DecimalWidth.ForBuilder(number, _scale) : throw new LossException(),
                (string member, DuckDBType.Enum) when !_members!.Contains(member) => throw new OverflowException(),
                _ => converted
            };
            if (converted?.GetType() != _clr) throw new InvalidCastException();
            return Keeps(value, converted) ? converted : throw new LossException();
        };
    }

    /// <summary>A conversion that would round or cut the value.</summary>
    public sealed class LossException : Exception;

    // A binary number into a DECIMAL: every digit of its shortest spelling when the column's scale holds them all,
    // where .NET's own conversion rounds to 15; else that conversion, cut to the scale.
    private decimal IntoDecimal(object number)
    {
        var spelling = ((IFormattable)number).ToString("R", CultureInfo.InvariantCulture);
        if (decimal.TryParse(spelling, NumberStyles.Float, CultureInfo.InvariantCulture, out var digits)
            && digits.Scale <= _scale && TextNumber.KeepsDigits(spelling, digits))
            return digits;
        var converted = number is float f ? (decimal)f : (decimal)(double)number;
        return converted.Scale > _scale ? decimal.Round(converted, _scale, MidpointRounding.ToZero) : converted;
    }

    // A number keeps its value when it converts back to it. A float or a double takes the nearest value it has of
    // a decimal, as does a float of a double: only an infinity stands for none of its numbers. One is no exact value
    // either: what a DECIMAL or an integer column keeps of it is written, since a computed amount carries a binary
    // remainder that refusing would make a failure. What a text and a timestamp into a date keep, the writers'
    // conversion has judged.
    private static bool Keeps(object value, object converted) => (value, converted) switch
    {
        (double or float, decimal or sbyte or byte or short or ushort or int or uint or long or ulong or Int128 or UInt128) => true,
        (DateTime or DateTimeOffset, DateOnly) => true,
        // .NET spells it without its fraction, the month first.
        (DateTime, string) => false,
        (double number, float nearest) => float.IsFinite(nearest) || !double.IsFinite(number),
        (decimal, float or double) => true,
        (float or double or decimal, not (string or decimal)) or (not string, float or double or bool)
            => value.Equals(ValueConverter.ConvertValue(converted, value.GetType())),
        _ => true
    };

    private object Elements(object value)
    {
        if (value is string or byte[] or IDictionary || value is not IEnumerable elements) throw new InvalidCastException();

        var converted = new List<object?>();
        foreach (var element in elements) converted.Add(element is null ? null : _element!.Convert(element));
        return _arrayLength is { } length && converted.Count != length ? throw new OverflowException() : converted;
    }

    private static ArrowTypeResult? ArrowForm(DuckDBLogicalType type) => DuckTypes.DuckDBGetTypeId(type) switch
    {
        DuckDBType.Boolean => ArrowTypeMap.GetLogicalType(typeof(bool)),
        DuckDBType.TinyInt => ArrowTypeMap.GetLogicalType(typeof(sbyte)),
        DuckDBType.SmallInt => ArrowTypeMap.GetLogicalType(typeof(short)),
        DuckDBType.Integer => ArrowTypeMap.GetLogicalType(typeof(int)),
        DuckDBType.BigInt => ArrowTypeMap.GetLogicalType(typeof(long)),
        DuckDBType.HugeInt => ArrowTypeMap.GetLogicalType(typeof(Int128)),
        DuckDBType.UnsignedTinyInt => ArrowTypeMap.GetLogicalType(typeof(byte)),
        DuckDBType.UnsignedSmallInt => ArrowTypeMap.GetLogicalType(typeof(ushort)),
        DuckDBType.UnsignedInteger => ArrowTypeMap.GetLogicalType(typeof(uint)),
        DuckDBType.UnsignedBigInt => ArrowTypeMap.GetLogicalType(typeof(ulong)),
        DuckDBType.UnsignedHugeInt => ArrowTypeMap.GetLogicalType(typeof(UInt128)),
        DuckDBType.Float => ArrowTypeMap.GetLogicalType(typeof(float)),
        DuckDBType.Double => ArrowTypeMap.GetLogicalType(typeof(double)),
        DuckDBType.Decimal => new ArrowTypeResult(new Decimal128Type(DuckTypes.DuckDBDecimalWidth(type), DuckTypes.DuckDBDecimalScale(type))),
        DuckDBType.Varchar or DuckDBType.Enum => ArrowTypeMap.GetLogicalType(typeof(string)),
        DuckDBType.Blob => ArrowTypeMap.GetLogicalType(typeof(byte[])),
        DuckDBType.Uuid => ArrowTypeMap.GetLogicalType(typeof(Guid)),
        DuckDBType.Date => ArrowTypeMap.GetLogicalType(typeof(DateOnly)),
        DuckDBType.Time => ArrowTypeMap.GetLogicalType(typeof(TimeOnly)),
        DuckDBType.Timestamp => ArrowTypeMap.GetLogicalType(typeof(DateTime)),
        DuckDBType.TimestampTz => ArrowTypeMap.GetLogicalType(typeof(DateTimeOffset)),
        DuckDBType.List or DuckDBType.Array => ListForm(type),
        _ => null
    };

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
